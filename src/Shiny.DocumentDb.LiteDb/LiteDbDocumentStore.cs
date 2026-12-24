using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using LiteDB;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;

namespace Shiny.DocumentDb.LiteDb;

public partial class LiteDbDocumentStore : DocumentProviderBase, IDocumentStore, ITemporalDocumentStore, IObservableDocumentStore, IUnitOfWorkEngine, IDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    readonly LiteDatabase db;
    readonly LiteDbDocumentStoreOptions options;
    readonly JsonSerializerOptions jsonOptions;
    readonly IdAccessorCache idCache;
    Action<string>? logging;
    // When set, change notifications are buffered until the active transaction commits. AsyncLocal (not a plain
    // field) so concurrent units of work — and direct writes racing an open unit — each have their own buffer
    // and don't clobber one another's notifications.

    /// <inheritdoc />
    public IAsyncEnumerable<DocumentChange<T>> NotifyOnChange<T>(CancellationToken cancellationToken = default) where T : class
        => this.Broadcaster.Observe<T>(cancellationToken);


    /// <summary>Constructs the store and wires DI-registered interceptors from <paramref name="serviceProvider"/>
    /// (so container-registered <see cref="IDocumentInterceptor"/>s fire alongside options-registered ones, and a
    /// scoped interceptor can resolve <see cref="DocumentWriteContext.Services"/>).</summary>
    public LiteDbDocumentStore(LiteDbDocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        this.AttachServiceProvider(serviceProvider);
        this.logging = DocumentStoreLogging.Compose(this.logging, this.Logger);
    }

    public LiteDbDocumentStore(LiteDbDocumentStoreOptions options)
    {
        this.options = options;
        this.db = new LiteDatabase(options.ConnectionString);
        this.jsonOptions = options.JsonSerializerOptions ?? new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
        this.logging = options.Logging;
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);
        options.ResolveVersionJsonPaths(this.jsonOptions);
        options.ResolveComputedJsonNames(this.jsonOptions);
        DocumentConfigurationValidator.Validate(options);
    }

    public void Dispose()
    {
        if (!this.DisposeSuppressed)
            this.db.Dispose();
    }

    void Log(string message) => this.logging?.Invoke(message);

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);

    string ResolveCollectionName<T>() => this.options.ResolveCollectionName(this.ResolveTypeName<T>());

    ILiteCollection<BsonDocument> GetCollection<T>() => this.db.GetCollection<BsonDocument>(this.ResolveCollectionName<T>());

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
        => Shiny.DocumentDb.Internal.DocumentShapes.Serialize(value, typeInfo, options);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static T? Deserialize<T>(string json, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => Shiny.DocumentDb.Internal.DocumentShapes.Deserialize(json, typeInfo, options);

    // The document body as stored: serialized, minus any DocumentMetadata property — the envelope owns those values.
    string SerializeBody<T>(T value, JsonTypeInfo<T>? typeInfo)
        => MetadataSupport.StripFromBody(Serialize(value, typeInfo, this.jsonOptions), this.MetadataFor(typeInfo));

    DocumentMetadataAccessor? MetadataFor<T>(JsonTypeInfo<T>? typeInfo) => MetadataSupport.For(typeInfo, this.jsonOptions);

    // Stamps the instance a caller just wrote with the exact timestamp stored on its envelope. CreatedAt only when
    // this write is known to have created the row.
    void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTimeOffset now, bool inserted) where T : class
        => this.MetadataFor(typeInfo)?.StampWrite(document, now, inserted ? now : null);

    // Envelope timestamps are ISO-8601 round-trip strings, which keep every tick — the value stamped on a written
    // instance is exactly the one read back, so no truncation is needed.
    static string ToEnvelopeTimestamp(DateTimeOffset value) => value.ToString("o", CultureInfo.InvariantCulture);

    static DateTimeOffset FromEnvelopeTimestamp(BsonValue value) => MetadataSupport.FromValue(value.RawValue) ?? default;

    static BsonDocument CreateBsonDocument(string id, string typeName, string json, DateTimeOffset now)
    {
        var stamp = ToEnvelopeTimestamp(now);
        return new BsonDocument
        {
            ["_id"] = $"{typeName}:{id}",
            ["Id"] = id,
            ["TypeName"] = typeName,
            ["Data"] = json,
            ["CreatedAt"] = stamp,
            ["UpdatedAt"] = stamp
        };
    }

    string GenerateId<T>(IdAccessor<T> accessor, string typeName) where T : class
    {
        switch (accessor.Kind)
        {
            case IdKind.Guid:
                return Guid.NewGuid().ToString("N");

            case IdKind.String:
                return Guid.NewGuid().ToString();

            case IdKind.Int:
            case IdKind.Long:
                var collection = this.GetCollection<T>();
                var maxDoc = collection
                    .Find(LiteDB.Query.EQ("TypeName", typeName))
                    .Select(d => d["Id"].AsString)
                    .Select(s => long.TryParse(s, CultureInfo.InvariantCulture, out var v) ? v : 0L)
                    .DefaultIfEmpty(0L)
                    .Max();
                return (maxDoc + 1).ToString(CultureInfo.InvariantCulture);

            case IdKind.Custom:
                return accessor.GenerateOrThrow();

            default:
                throw new InvalidOperationException($"Unsupported Id kind: {accessor.Kind}");
        }
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static string ResolvePropertyPath<T>(Expression<Func<T, object>> property, JsonSerializerOptions options, JsonTypeInfo<T>? typeInfo)
        => typeInfo != null
            ? IndexExpressionHelper.ResolveJsonPath(property, options, typeInfo)
            : IndexExpressionHelper.ResolveJsonPath(property, options);

    // ── IDocumentStore ──────────────────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        return new LiteDbDocumentQuery<T>(this, typeInfo);
    }

    protected override InterceptorPipeline Interceptors => this.options.Interceptors;
    protected override DocumentMappingRegistry Mappings => this.options.Mappings;
    protected override IdAccessorCache IdCache => this.idCache;
    protected override JsonTypeInfo<T>? ResolveTypeInfo<T>(JsonTypeInfo<T>? provided) where T : class => this.FindTypeInfo(provided);
    protected override string ResolveDocumentTypeName<T>() where T : class => this.ResolveTypeName<T>();

    public Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("insert", typeof(T).Name, () => this.InsertImpl(document, jsonTypeInfo, cancellationToken));

    async Task InsertImpl<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var write = await this.BeginWriteAsync(DocumentOperation.Insert, document, null, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return;
        var (typeInfo, typeName, versionMapping) = (write.TypeInfo, write.TypeName, write.VersionMapping);
        document = write.Doc;

        // An int / long id the store generates is max + 1, which a concurrent insert can take first — the insert is
        // retried with a fresh id when that happens. A caller-supplied id that already exists is an error.
        var generated = write.Accessor.IsDefaultId(document) && write.Accessor.Kind is IdKind.Int or IdKind.Long;
        var preparedBlobs = this.PrepareBlobs(document);
        var collection = this.GetCollection<T>();
        var now = DateTimeOffset.UtcNow;

        var id = await this.OnDbAsync(() =>
        {
            for (var attempt = 0; ; attempt++)
            {
                var candidate = attempt == 0
                    ? this.ResolveInsertId(write, accessor => this.GenerateId(accessor, typeName))
                    : this.RegenerateId(write.Accessor, document, typeName);
                versionMapping?.SetVersion(document, 1);
                var json = this.SerializeBody(document, typeInfo);
                var compositeId = $"{typeName}:{candidate}";

                var duplicate = collection.FindById(compositeId) != null
                    || !this.TryInsertDocument<T>(collection, candidate, typeName, json, now, preparedBlobs, typeInfo);
                if (!duplicate)
                    return candidate;
                if (!generated || attempt >= AutoIdMaxAttempts)
                    throw new InvalidOperationException(
                        $"A document of type '{typeName}' with Id '{candidate}' already exists.");
            }
        }).ConfigureAwait(false);
        this.StampWritten(document, typeInfo, now, inserted: true);
        await this.CompleteWriteAsync(write, id, versionMapping?.GetVersion(document) ?? 1, DocumentChangeType.Inserted, document, cancellationToken).ConfigureAwait(false);
    }

    // Retries an int / long auto-id insert (or batch) gets when a concurrent writer claimed the same max + 1.
    const int AutoIdMaxAttempts = 16;

    // Upper bound on compare-and-set retries when concurrent writers keep changing a document under an update.
    const int CasMaxAttempts = 16;

    string RegenerateId<T>(IdAccessor<T> accessor, T document, string typeName) where T : class
    {
        var id = this.GenerateId(accessor, typeName);
        accessor.SetId(document, id);
        return id;
    }

    // Writes one new document with its unique reservations, blobs and history in a LiteDB transaction begun and ended
    // on this thread. False when the primary key collided with a concurrent insert of the same id: LiteDB has already
    // written the data block by then, so the transaction is rolled back. Inside a unit of work (the unit's transaction
    // is already open, BeginTrans returns false) the collision is thrown instead, failing the unit.
    bool TryInsertDocument<T>(
        ILiteCollection<BsonDocument> collection,
        string id,
        string typeName,
        string json,
        DateTimeOffset now,
        IReadOnlyList<PreparedBlobRow> preparedBlobs,
        JsonTypeInfo<T>? typeInfo,
        TemporalOperation historyOperation = TemporalOperation.Inserted) where T : class
    {
        var uniqueEntries = this.UniqueEntries(typeName, json, typeInfo);
        this.Log($"LiteDB INSERT into {this.ResolveCollectionName<T>()} Id={id}");
        var owns = this.db.BeginTrans();
        try
        {
            collection.Insert(CreateBsonDocument(id, typeName, json, now));
        }
        catch (LiteException ex) when (owns && ex.ErrorCode == LiteException.INDEX_DUPLICATE_KEY)
        {
            this.db.Rollback();
            return false;
        }
        catch
        {
            if (owns)
                this.db.Rollback();
            throw;
        }

        try
        {
            this.SyncUniqueEntries<T>(typeName, id, [], uniqueEntries);
            this.SyncBlobs<T>(id, typeName, preparedBlobs, prune: false);
            this.AppendHistory<T>(id, typeName, historyOperation, json);
            if (owns)
                this.db.Commit();
            return true;
        }
        catch
        {
            if (owns)
                this.db.Rollback();
            throw;
        }
    }

    // Atomic compare-and-set of a document body: LiteDB evaluates the predicate under the collection's write lock, so
    // the body is replaced only while it still equals the one the caller read. False when it changed (or vanished).
    static bool TryReplaceData(ILiteCollection<BsonDocument> collection, string compositeId, string expectedData, string newData, string updatedAt)
        => collection.UpdateMany(
            BsonExpression.Create("{ _id: $._id, Id: $.Id, TypeName: $.TypeName, Data: @0, CreatedAt: $.CreatedAt, UpdatedAt: @1 }", newData, updatedAt),
            BsonExpression.Create("_id = @0 AND Data = @1", compositeId, expectedData)) == 1;

    public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_insert", typeof(T).Name, () => this.BatchInsertImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchInsertImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var versionMapping = this.options.ResolveVersionMapping(typeof(T));
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();

        var docList = documents as IReadOnlyList<T> ?? documents.ToList();

        // Per-doc BeforeWrite before serialization.
        DocumentWriteContext[]? ctxs = null;
        if (this.HasPerDocInterceptors)
        {
            var mutableDocs = docList.ToList();
            ctxs = await this.RunBeforeWriteBatchAsync(mutableDocs, typeName, cancellationToken).ConfigureAwait(false);
            docList = mutableDocs;
        }

        if (docList.Count == 0)
            return 0;

        // Which documents get a store-generated id — remembered so a retry after a concurrent auto-id collision
        // regenerates exactly those.
        var generate = docList.Select(d => accessor.IsDefaultId(d)).ToArray();
        if (accessor.Kind == IdKind.String && generate.Any(g => g))
            throw new InvalidOperationException(
                $"Insert requires a non-empty string Id on '{typeof(T).Name}'. " +
                "String Id properties are not auto-generated during Insert.");

        var now = DateTimeOffset.UtcNow;
        var inserted = await this.OnDbAsync(() =>
        {
            for (var attempt = 0; ; attempt++)
            {
                var batch = this.PrepareBatch(docList, generate, accessor, versionMapping, typeInfo, typeName, now);
                var outcome = this.TryInsertBatch<T>(collection, batch, typeName, typeInfo, now);
                if (outcome != null)
                    return outcome;
                if (attempt >= AutoIdMaxAttempts)
                    throw new InvalidOperationException(
                        $"Could not generate unique Ids for a batch of '{typeName}' documents; concurrent inserts kept taking them.");
            }
        }).ConfigureAwait(false);

        // AfterWrite runs once the batch has committed, as it does for a single Insert — never between BeginTrans and
        // Commit, where an awaited interceptor would resume on another thread outside the LiteDB transaction.
        for (var i = 0; i < inserted.Count; i++)
        {
            this.StampWritten(inserted[i].document, typeInfo, now, inserted: true);
            if (ctxs != null)
                await this.RunAfterWriteAsync(ctxs[i], inserted[i].id, versionMapping?.GetVersion(inserted[i].document) ?? 1, cancellationToken).ConfigureAwait(false);
        }

        foreach (var (id, document, _) in inserted)
            this.PublishChange(DocumentChangeType.Inserted, id, document);
        return inserted.Count;
    }

    List<(string id, T document, string json)> PrepareBatch<T>(
        IReadOnlyList<T> docList,
        bool[] generate,
        IdAccessor<T> accessor,
        VersionMapping? versionMapping,
        JsonTypeInfo<T>? typeInfo,
        string typeName,
        DateTimeOffset now) where T : class
    {
        var batch = new List<(string id, T document, string json)>(docList.Count);
        long nextInt = -1;
        for (var i = 0; i < docList.Count; i++)
        {
            var document = docList[i];
            string id;
            if (!generate[i])
            {
                id = accessor.GetIdAsString(document);
            }
            else if (accessor.Kind is IdKind.Int or IdKind.Long)
            {
                nextInt = nextInt < 0 ? long.Parse(this.GenerateId(accessor, typeName), CultureInfo.InvariantCulture) : nextInt + 1;
                id = nextInt.ToString(CultureInfo.InvariantCulture);
                accessor.SetId(document, id);
            }
            else
            {
                id = this.GenerateId(accessor, typeName);
                accessor.SetId(document, id);
            }

            versionMapping?.SetVersion(document, 1);
            batch.Add((id, document, this.SerializeBody(document, typeInfo)));
        }
        return batch;
    }

    // Inserts the whole batch in one LiteDB transaction (begun and committed on this thread). Null when a store-generated
    // id collided with a concurrent insert — the transaction is rolled back and the caller regenerates and retries.
    List<(string id, T document, string json)>? TryInsertBatch<T>(
        ILiteCollection<BsonDocument> collection,
        List<(string id, T document, string json)> batch,
        string typeName,
        JsonTypeInfo<T>? typeInfo,
        DateTimeOffset now) where T : class
    {
        if (batch.Select(b => b.id).Distinct(StringComparer.Ordinal).Count() != batch.Count)
            throw new InvalidOperationException(
                $"A document of type '{typeName}' has a duplicate Id in the batch.");

        // Inside a unit of work the unit's transaction is already open on this thread (BeginTrans returns false): the
        // batch joins it and the unit decides the outcome.
        var owns = this.db.BeginTrans();
        try
        {
            var existing = batch.Where(b => collection.FindById($"{typeName}:{b.id}") != null).Select(b => b.id).FirstOrDefault();
            if (existing != null)
                throw new InvalidOperationException(
                    $"A document of type '{typeName}' with Id '{existing}' already exists.");

            // Claimed in order, so a value repeated inside the batch collides with its earlier occurrence.
            foreach (var (id, _, json) in batch)
                this.SyncUniqueEntries<T>(typeName, id, [], this.UniqueEntries(typeName, json, typeInfo));

            this.Log($"LiteDB BATCH INSERT {batch.Count} docs into {this.ResolveCollectionName<T>()}");
            collection.InsertBulk(batch.Select(b => CreateBsonDocument(b.id, typeName, b.json, now)));
            foreach (var (id, _, json) in batch)
                this.AppendHistory<T>(id, typeName, TemporalOperation.Inserted, json);
            if (owns)
                this.db.Commit();
            return batch;
        }
        catch (LiteException ex) when (owns && ex.ErrorCode == LiteException.INDEX_DUPLICATE_KEY)
        {
            this.db.Rollback();
            return null;
        }
        catch
        {
            if (owns)
                this.db.Rollback();
            throw;
        }
    }

    public Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("update", typeof(T).Name, () => this.UpdateImpl(document, jsonTypeInfo, cancellationToken));

    async Task UpdateImpl<T>(T document, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var write = await this.BeginWriteAsync(DocumentOperation.Update, document, null, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return;
        var (typeInfo, typeName, versionMapping) = (write.TypeInfo, write.TypeName, write.VersionMapping);
        document = write.Doc;

        var id = this.RequireDocumentId(write);
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{id}";
        var preparedBlobs = this.PrepareBlobs(document);
        var expectedVersion = versionMapping?.GetVersion(document) ?? 0;

        // Read, version-check and write as one compare-and-set: the body is replaced only while it is still the one the
        // version was checked against, so a concurrent update can't slip in between (a lost update). When it did change,
        // the check is redone against the new body — a versioned type then fails with ConcurrencyException.
        var now = await this.OnDbAsync(() =>
        {
            for (var attempt = 0; ; attempt++)
            {
                var existing = collection.FindById(compositeId);
                if (existing == null || !this.PassesFiltersForStored<T>(existing, typeInfo))
                    throw new InvalidOperationException(
                        $"No document of type '{typeName}' with Id '{id}' was found to update.");

                var storedData = existing["Data"].AsString;
                if (versionMapping != null)
                {
                    var storedVersion = JsonNode.Parse(storedData)!.AsObject()[versionMapping.JsonPath]?.GetValue<int>() ?? 0;
                    if (storedVersion != expectedVersion)
                        throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);
                    versionMapping.SetVersion(document, expectedVersion + 1);
                }

                var uniqueBefore = this.UniqueEntries(typeName, storedData, typeInfo);
                var json = this.SerializeBody(document, typeInfo);
                var uniqueAfter = this.UniqueEntries(typeName, json, typeInfo);
                var stamp = DateTimeOffset.UtcNow;

                this.Log($"LiteDB UPDATE {this.ResolveCollectionName<T>()} Id={id}");
                var written = this.WithTransaction(() =>
                {
                    if (!TryReplaceData(collection, compositeId, storedData, json, ToEnvelopeTimestamp(stamp)))
                        return false;
                    this.SyncUniqueEntries<T>(typeName, id, uniqueBefore, uniqueAfter);
                    this.SyncBlobs<T>(id, typeName, preparedBlobs, prune: true);
                    this.AppendHistory<T>(id, typeName, TemporalOperation.Updated, json);
                    return true;
                });
                if (written)
                    return stamp;

                versionMapping?.SetVersion(document, expectedVersion);
                if (attempt >= CasMaxAttempts)
                    throw new InvalidOperationException(
                        $"Document '{id}' of type '{typeName}' kept changing while it was being updated. Retry the write.");
            }
        }).ConfigureAwait(false);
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

        if (accessor.IsDefaultId(patch))
            throw new InvalidOperationException(
                $"Upsert requires a non-default Id on the document. " +
                $"Set the Id property on '{typeof(T).Name}' before calling Upsert.");

        var id = accessor.GetIdAsString(patch);
        var preparedBlobs = this.PrepareBlobs(patch);
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{id}";
        var callerVersion = versionMapping?.GetVersion(patch) ?? 0;

        // Read-merge-write as a compare-and-set: the merge is written only while the stored body is still the one it
        // was computed from, and a concurrent first insert of the same id turns this attempt into a merge on retry.
        var (now, inserted) = await this.OnDbAsync(() =>
        {
            for (var attempt = 0; ; attempt++)
            {
                versionMapping?.SetVersion(patch, callerVersion);
                var existing = collection.FindById(compositeId);
                var stamp = DateTimeOffset.UtcNow;
                bool written;
                if (existing == null)
                {
                    versionMapping?.SetVersion(patch, 1);
                    var patchJson = StripNullProperties(this.SerializeBody(patch, typeInfo));
                    written = this.TryInsertDocument<T>(collection, id, typeName, patchJson, stamp, preparedBlobs, typeInfo, TemporalOperation.Updated);
                }
                else
                {
                    var originalJson = existing["Data"].AsString;
                    if (versionMapping != null)
                    {
                        var storedVersion = JsonNode.Parse(originalJson)!.AsObject()[versionMapping.JsonPath]?.GetValue<int>() ?? 0;
                        if (callerVersion > 0 && storedVersion != callerVersion)
                            throw new ConcurrencyException(typeName, id, callerVersion, storedVersion);
                        versionMapping.SetVersion(patch, storedVersion + 1);
                    }

                    var patchJson = StripNullProperties(this.SerializeBody(patch, typeInfo));
                    var merged = MergeJson(originalJson, patchJson);
                    // The merged body, not the patch, is what the document holds afterwards.
                    var uniqueBefore = this.UniqueEntries(typeName, originalJson, typeInfo);
                    var uniqueAfter = this.UniqueEntries(typeName, merged, typeInfo);

                    this.Log($"LiteDB UPSERT (merge) {this.ResolveCollectionName<T>()} Id={id}");
                    written = this.WithTransaction(() =>
                    {
                        if (!TryReplaceData(collection, compositeId, originalJson, merged, ToEnvelopeTimestamp(stamp)))
                            return false;
                        this.SyncUniqueEntries<T>(typeName, id, uniqueBefore, uniqueAfter);
                        this.SyncBlobs<T>(id, typeName, preparedBlobs, prune: false);
                        this.AppendHistory<T>(id, typeName, TemporalOperation.Updated, merged);
                        return true;
                    });
                }
                if (written)
                    return (stamp, existing == null);

                if (attempt >= CasMaxAttempts)
                {
                    versionMapping?.SetVersion(patch, callerVersion);
                    throw new InvalidOperationException(
                        $"Document '{id}' of type '{typeName}' kept changing while it was being upserted. Retry the write.");
                }
            }
        }).ConfigureAwait(false);

        // Unlike a relational upsert, the branch taken is known here — CreatedAt is stamped only when this created the row.
        this.StampWritten(patch, typeInfo, now, inserted);
        await this.CompleteWriteAsync(write, id, versionMapping?.GetVersion(patch), DocumentChangeType.Updated, patch, cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("set_property", typeof(T).Name, () => this.SetPropertyImpl(id, property, value, jsonTypeInfo, cancellationToken), r => r ? 1 : 0);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    Task<bool> SetPropertyImpl<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{resolvedId}";

        return this.OnDbAsync<bool>(() =>
        {
            var existing = collection.FindById(compositeId);
            if (existing == null || !this.PassesFiltersForStored<T>(existing, typeInfo))
                return false;

            var dataJson = existing["Data"].AsString;
            var node = JsonNode.Parse(dataJson)!.AsObject();
            Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(node, jsonPath, value, this.jsonOptions);

            var updatedJson = node.ToJsonString();
            var uniqueBefore = this.UniqueEntries(typeName, dataJson, typeInfo);
            var uniqueAfter = this.UniqueEntries(typeName, updatedJson, typeInfo);
            existing["Data"] = updatedJson;
            existing["UpdatedAt"] = ToEnvelopeTimestamp(DateTimeOffset.UtcNow);

            this.Log($"LiteDB SET PROPERTY {this.ResolveCollectionName<T>()} Id={resolvedId} Path={jsonPath}");
            this.WithUniqueTransaction<T>(() =>
            {
                this.SyncUniqueEntries<T>(typeName, resolvedId, uniqueBefore, uniqueAfter);
                collection.Update(existing);
            });
            this.AppendHistory<T>(resolvedId, typeName, TemporalOperation.Updated, null);
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
            return true;
        });
    }

    public Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove_property", typeof(T).Name, () => this.RemovePropertyImpl(id, property, jsonTypeInfo, cancellationToken), r => r ? 1 : 0);

    Task<bool> RemovePropertyImpl<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{resolvedId}";

        return this.OnDbAsync<bool>(() =>
        {
            var existing = collection.FindById(compositeId);
            if (existing == null || !this.PassesFiltersForStored<T>(existing, typeInfo))
                return false;

            var dataJson = existing["Data"].AsString;
            var node = JsonNode.Parse(dataJson)!.AsObject();
            RemoveNestedProperty(node, jsonPath);

            var updatedJson = node.ToJsonString();
            var uniqueBefore = this.UniqueEntries(typeName, dataJson, typeInfo);
            var uniqueAfter = this.UniqueEntries(typeName, updatedJson, typeInfo);
            existing["Data"] = updatedJson;
            existing["UpdatedAt"] = ToEnvelopeTimestamp(DateTimeOffset.UtcNow);

            this.Log($"LiteDB REMOVE PROPERTY {this.ResolveCollectionName<T>()} Id={resolvedId} Path={jsonPath}");
            this.WithUniqueTransaction<T>(() =>
            {
                this.SyncUniqueEntries<T>(typeName, resolvedId, uniqueBefore, uniqueAfter);
                collection.Update(existing);
            });
            this.AppendHistory<T>(resolvedId, typeName, TemporalOperation.Updated, null);
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
            return true;
        });
    }

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{resolvedId}";

        return this.OnDbAsync<T?>(() =>
        {
            this.Log($"LiteDB GET {this.ResolveCollectionName<T>()} Id={resolvedId}");
            var doc = collection.FindById(compositeId);
            if (doc == null)
                return null;

            var deserialized = this.Materialize(doc, typeInfo);
            if (deserialized != null && !this.PassesGlobalFilters(deserialized))
                return null;
            return deserialized;
        });
    }

    public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get_diff", typeof(T).Name, () => this.GetDiffImpl(id, modified, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    Task<JsonPatchDocument<T>?> GetDiffImpl<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{resolvedId}";

        return this.OnDbAsync<JsonPatchDocument<T>?>(() =>
        {
            var doc = collection.FindById(compositeId);
            if (doc == null || !this.PassesFiltersForStored<T>(doc, typeInfo))
                return null;

            var originalJson = doc["Data"].AsString;
            var modifiedJson = this.SerializeBody(modified, typeInfo);
            var patch = JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
            return patch;
        });
    }

    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("LiteDB does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("LiteDB does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        if (!string.IsNullOrWhiteSpace(whereClause))
            throw new NotSupportedException("LiteDB does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();

        return this.OnDbAsync<int>(() =>
        {
            this.Log($"LiteDB COUNT {this.ResolveCollectionName<T>()}");
            var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;
            if (!hasFilters)
            {
                var fastCount = collection.Count(LiteDB.Query.EQ("TypeName", typeName));
                return fastCount;
            }
            var docs = collection.Find(LiteDB.Query.EQ("TypeName", typeName));
            var count = 0;
            foreach (var d in docs)
                if (this.PassesFiltersForStored<T>(d, null))
                    count++;
            return count;
        });
    }

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        var write = await this.BeginWriteAsync<T>(DocumentOperation.Delete, null, id, null, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return write.CancelResult;
        var typeName = write.TypeName;
        var resolvedId = write.Accessor.ResolveId(id);
        var collection = this.GetCollection<T>();
        var compositeId = $"{typeName}:{resolvedId}";

        var deleted = await this.OnDbAsync(() =>
        {
            var existing = collection.FindById(compositeId);
            if (existing == null || !this.PassesFiltersForStored<T>(existing, null))
                return false;

            this.Log($"LiteDB DELETE {this.ResolveCollectionName<T>()} Id={resolvedId}");
            var uniqueBefore = this.UniqueEntries<T>(typeName, existing["Data"].AsString, null);
            var removed = this.WithUniqueTransaction<T, bool>(() =>
            {
                var removed = collection.Delete(compositeId);
                if (removed)
                    this.SyncUniqueEntries<T>(typeName, resolvedId, uniqueBefore, []);
                return removed;
            });
            if (removed)
            {
                this.DeleteBlobs<T>(resolvedId, typeName);
                this.AppendHistory<T>(resolvedId, typeName, TemporalOperation.Removed, null);
            }
            return removed;
        }).ConfigureAwait(false);
        if (deleted)
        {
            await this.CompleteWriteAsync<T>(write, resolvedId, null, DocumentChangeType.Removed, null, cancellationToken, contextId: id).ConfigureAwait(false);
        }
        return deleted;
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        this.Log($"LiteDB CLEAR {this.ResolveCollectionName<T>()}");
        var count = await this.OnDbAsync(() => this.WithUniqueTransaction<T, int>(() =>
        {
            if (!hasFilters)
            {
                if (this.HasUniqueIndexes<T>())
                    this.GetUniqueCollection<T>().DeleteMany(LiteDB.Query.EQ("TypeName", typeName));
                return collection.DeleteMany(LiteDB.Query.EQ("TypeName", typeName));
            }

            var deleted = 0;
            var docs = collection.Find(LiteDB.Query.EQ("TypeName", typeName)).ToList();
            foreach (var d in docs)
            {
                if (this.PassesFiltersForStored<T>(d, null) && collection.Delete(d["_id"]))
                {
                    this.SyncUniqueEntries<T>(typeName, d["Id"].AsString, this.UniqueEntries<T>(typeName, d["Data"].AsString, null), []);
                    deleted++;
                }
            }
            return deleted;
        })).ConfigureAwait(false);
        await this.RunAfterBulkAsync(bulkCtx, count, cancellationToken).ConfigureAwait(false);
        if (count > 0)
            this.PublishChange<T>(DocumentChangeType.Cleared, "", null);
        return count;
    }

    /// <summary>LiteDB runs a unit of work inside a real <c>BeginTrans</c>/<c>Commit</c> transaction.</summary>
    public bool SupportsTransactions => true;

    /// <inheritdoc />

    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.Tracker.Track("transaction", "(transaction)", () => this.RunUnitAsyncImpl(work, cancellationToken));

    async Task RunUnitAsyncImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        if (this.unitThread.Value != null)
            throw new InvalidOperationException("Nested sessions / units of work are not supported inside a transaction.");

        // The unit's transaction lives on its own thread (see LiteDbDocumentStore.Threading): BeginTrans, every LiteDB
        // call the unit's operations make, and Commit / Rollback all run there however the unit's awaits resume.
        using var unit = new LiteDbTransactionThread();
        await unit.Run(() => this.db.BeginTrans()).ConfigureAwait(false);

        // Buffer change notifications until the transaction commits. Both AsyncLocals are set inside this async
        // method, so they flow into the unit's work and are gone again once it returns.
        var buffer = new List<Action>();
        this.PendingChanges.Value = buffer;
        this.unitThread.Value = unit;
        try
        {
            await work(new LiteDbTransactionalStore(this), cancellationToken).ConfigureAwait(false);
            await unit.Run(() => this.db.Commit()).ConfigureAwait(false);
        }
        catch
        {
            await unit.Run(() => this.db.Rollback()).ConfigureAwait(false);
            throw;
        }
        finally
        {
            this.unitThread.Value = null;
            this.PendingChanges.Value = null;
        }

        foreach (var emit in buffer)
            emit();
    }

    public Task Backup(string destinationPath, CancellationToken cancellationToken = default)
    {
        this.db.Checkpoint();
        var connectionParts = this.options.ConnectionString.Split(';')
            .Select(p => p.Trim())
            .FirstOrDefault(p => p.StartsWith("Filename=", StringComparison.OrdinalIgnoreCase));

        if (connectionParts == null)
            throw new NotSupportedException("Backup requires a file-based LiteDB connection string with a Filename parameter.");

        var sourcePath = connectionParts["Filename=".Length..];
        File.Copy(sourcePath, destinationPath, overwrite: true);
        return Task.CompletedTask;
    }

    // ── Internal helpers used by LiteDbDocumentQuery ────────────────────

    // Query candidates: streamed lazily outside a unit of work; inside one they are read on the unit's thread (so the
    // query sees the unit's own uncommitted writes) and buffered.
    internal async Task<IEnumerable<T>> LoadDocumentsAsync<T>(string typeName, JsonTypeInfo<T>? typeInfo) where T : class
        => this.unitThread.Value == null
            ? this.LoadDocuments(typeName, typeInfo)
            : await this.OnDbAsync(() => this.LoadDocuments(typeName, typeInfo).ToList()).ConfigureAwait(false);

    IEnumerable<T> LoadDocuments<T>(string typeName, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var collection = this.GetCollection<T>();
        var docs = collection.Find(LiteDB.Query.EQ("TypeName", typeName));

        foreach (var doc in docs)
        {
            var obj = this.Materialize(doc, typeInfo);
            if (obj != null)
                yield return obj;
        }
    }

    // ── Full-text search (in-memory TF-IDF fallback — LiteDB has no native FTS) ──

    public bool SupportsFullText => true;

    public Task<IReadOnlyList<FullTextResult<T>>> FullTextSearch<T>(
        string searchText,
        int maxResults = 50,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("full_text_search", typeof(T).Name, () => this.FullTextSearchImpl(searchText, maxResults, filter, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<FullTextResult<T>>> FullTextSearchImpl<T>(
        string searchText,
        int maxResults,
        Expression<Func<T, bool>>? filter,
        CancellationToken cancellationToken) where T : class
    {
        var mapping = this.options.ResolveFullTextMapping(typeof(T))
            ?? throw new InvalidOperationException(
                $"No full-text mapping is registered for '{typeof(T).Name}'. " +
                $"Call MapFullTextProperty<{typeof(T).Name}>(...) at startup.");
        ArgumentException.ThrowIfNullOrEmpty(searchText);
        if (maxResults <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxResults), "maxResults must be > 0.");

        var typeInfo = this.FindTypeInfo<T>(null);
        IEnumerable<T> items = await this.LoadDocumentsAsync(this.ResolveTypeName<T>(), typeInfo).ConfigureAwait(false);
        if (filter != null)
        {
            var compiled = ExpressionInterpreter.Interpret(filter);
            items = items.Where(compiled);
        }

        var docs = items
            .Select(d => (Document: d, Text: FullTextMappingFactory.ExtractText(mapping, d)))
            .ToList();
        return InMemoryFullTextSearch.Rank(docs, searchText, maxResults);
    }

    internal Task<int> DeleteDocumentsAsync<T>(string typeName, Func<T, bool> predicate, JsonTypeInfo<T>? typeInfo) where T : class
        => this.OnDbAsync(() => this.DeleteDocuments(typeName, predicate, typeInfo));

    int DeleteDocuments<T>(string typeName, Func<T, bool> predicate, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var collection = this.GetCollection<T>();
        var docs = collection.Find(LiteDB.Query.EQ("TypeName", typeName));
        var toDelete = new List<BsonDocument>();

        foreach (var doc in docs)
        {
            var obj = this.Materialize(doc, typeInfo);
            if (obj != null && predicate(obj))
                toDelete.Add(doc);
        }

        this.WithUniqueTransaction<T>(() =>
        {
            foreach (var doc in toDelete)
            {
                collection.Delete(doc["_id"]);
                this.SyncUniqueEntries<T>(typeName, doc["Id"].AsString, this.UniqueEntries(typeName, doc["Data"].AsString, typeInfo), []);
            }
        });

        return toDelete.Count;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    internal Task<int> UpdateDocumentPropertyAsync<T>(
        string typeName,
        Func<T, bool> predicate,
        string jsonPath,
        object? value,
        JsonTypeInfo<T>? typeInfo) where T : class
        => this.OnDbAsync(() => this.UpdateDocumentProperty(typeName, predicate, jsonPath, value, typeInfo));

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    int UpdateDocumentProperty<T>(
        string typeName,
        Func<T, bool> predicate,
        string jsonPath,
        object? value,
        JsonTypeInfo<T>? typeInfo) where T : class
    {
        var collection = this.GetCollection<T>();
        var docs = collection.Find(LiteDB.Query.EQ("TypeName", typeName)).ToList();

        // One transaction for the whole set when unique indexes are mapped: a document that would collide rolls back
        // the ones already updated, the same all-or-nothing a relational UPDATE gives.
        return this.WithUniqueTransaction<T, int>(() =>
        {
            var count = 0;
            foreach (var doc in docs)
            {
                var json = doc["Data"].AsString;
                var obj = this.Materialize(doc, typeInfo);
                if (obj != null && predicate(obj))
                {
                    var node = JsonNode.Parse(json)!.AsObject();
                    Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(node, jsonPath, value, this.jsonOptions);
                    var updatedJson = node.ToJsonString();
                    this.SyncUniqueEntries<T>(typeName, doc["Id"].AsString, this.UniqueEntries(typeName, json, typeInfo), this.UniqueEntries(typeName, updatedJson, typeInfo));
                    doc["Data"] = updatedJson;
                    doc["UpdatedAt"] = ToEnvelopeTimestamp(DateTimeOffset.UtcNow);
                    collection.Update(doc);
                    count++;
                }
            }
            return count;
        });
    }

    /// <summary>Everything the shared query base needs from this store, built once per root query.</summary>
    internal DocumentQueryContext<T> BuildQueryContext<T>(JsonTypeInfo<T>? typeInfo) where T : class
    {
        var computed = this.options.ResolveComputedMappings(typeof(T));
        return new DocumentQueryContext<T>
        {
            Store = this,
            TypeName = this.ResolveTypeName<T>(),
            Tracker = this.Tracker,
            Interceptors = this.options.Interceptors,
            JsonOptions = this.jsonOptions,
            TypeInfo = typeInfo,
            Filters = QueryContextFilters.Resolve<T>(this.options.ResolveQueryFilters(typeof(T))),
            ApplyComputed = QueryContextFilters.ApplyComputed<T>(computed),
            GetId = this.idCache.GetOrCreate(typeInfo).GetIdAsString,
            ComputedLookup = this.options.ResolveComputedLookup(typeof(T))
        };
    }

    internal string ResolveTypeNameFor<T>() => this.ResolveTypeName<T>();

    internal LiteDbDocumentStoreOptions Options => this.options;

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

    bool PassesFiltersForStored<T>(LiteDB.BsonDocument existing, JsonTypeInfo<T>? typeInfo) where T : class
    {
        if (this.options.ResolveQueryFilters(typeof(T)).Count == 0)
            return true;
        var doc = this.Materialize(existing, typeInfo);
        return doc != null && this.PassesGlobalFilters(doc);
    }

    internal JsonSerializerOptions JsonOptions => this.jsonOptions;
    internal InterceptorPipeline InterceptorPipeline => this.options.Interceptors;


    // ── Private helpers ────────────────────────────────────────────────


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
            {
                original[prop.Key] = JsonNode.Parse(MergeJson(origObj.ToJsonString(), patchObj.ToJsonString()));
            }
            else
            {
                original[prop.Key] = prop.Value?.DeepClone();
            }
        }

        return original.ToJsonString();
    }

    // ── Transactional wrapper ──────────────────────────────────────────

    sealed class LiteDbTransactionalStore(LiteDbDocumentStore owner) : IDocumentStore
    {
        public JsonSerializerOptions JsonSerializerOptions => owner.JsonSerializerOptions;

        public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
            => owner.Query(jsonTypeInfo);

        public Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.Insert(document, jsonTypeInfo, cancellationToken);

        public async Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        {
            // Already inside the unit's open transaction — insert per-document via the owner so
            // interceptors, history, duplicate handling, and change buffering all run. (Per-doc is
            // individually compensatable and keeps semantics identical to single Insert.)
            var count = 0;
            foreach (var document in documents)
            {
                await owner.Insert(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
                count++;
            }
            return count;
        }

        public Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.Update(document, jsonTypeInfo, cancellationToken);

        public Task Upsert<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.Upsert(patch, jsonTypeInfo, cancellationToken);

        public Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.SetProperty(id, property, value, jsonTypeInfo, cancellationToken);

        public Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.RemoveProperty(id, property, jsonTypeInfo, cancellationToken);

        public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.Get(id, jsonTypeInfo, cancellationToken);

        public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
            => owner.GetDiff(id, modified, jsonTypeInfo, cancellationToken);

        public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
            => owner.Query<T>(whereClause, jsonTypeInfo, parameters, cancellationToken);

        public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
            => owner.QueryStream<T>(whereClause, jsonTypeInfo, parameters, cancellationToken);

        public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
            => owner.Count<T>(whereClause, parameters, cancellationToken);

        public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
            => owner.Remove<T>(id, cancellationToken);

        public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
            => owner.Clear<T>(cancellationToken);

        public IDocumentSession OpenSession()
            => throw new InvalidOperationException("Nested sessions / units of work are not supported inside a transaction.");
        public IDocumentSession OpenSession(IServiceProvider scope)
            => throw new InvalidOperationException("Nested sessions / units of work are not supported inside a transaction.");

    }
}
