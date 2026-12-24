using Shiny.DocumentDb.Internal.Query;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using MongoDB.Bson;
using MongoDB.Driver;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb.MongoDb;

public partial class MongoDbDocumentStore : DocumentProviderBase, IDocumentStore, ITemporalDocumentStore, IDocumentMaintenance, IUnitOfWorkEngine, IDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    /// <inheritdoc />
    public async Task ClearAll(CancellationToken cancellationToken = default)
    {
        using var cursor = await this.database
            .ListCollectionNamesAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        var names = await cursor.ToListAsync(cancellationToken).ConfigureAwait(false);

        foreach (var name in names)
        {
            var collection = this.database.GetCollection<BsonDocument>(name);
            await collection
                .DeleteManyAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    readonly MongoDbDocumentStoreOptions options;
    readonly IMongoClient client;
    readonly IMongoDatabase database;
    readonly JsonSerializerOptions jsonOptions;
    readonly IdAccessorCache idCache;
    Action<string>? logging;
    // Collection full name → the text-index field set already ensured on it by this store.
    readonly System.Collections.Concurrent.ConcurrentDictionary<string, string> ftsIndexed = new();

    /// <summary>Constructs the store and wires DI-registered interceptors from <paramref name="serviceProvider"/>
    /// (so container-registered <see cref="IDocumentInterceptor"/>s fire alongside options-registered ones, and a
    /// scoped interceptor can resolve <see cref="DocumentWriteContext.Services"/>).</summary>
    public MongoDbDocumentStore(MongoDbDocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        this.AttachServiceProvider(serviceProvider);
        this.logging = DocumentStoreLogging.Compose(this.logging, this.Logger);
    }

    public MongoDbDocumentStore(MongoDbDocumentStoreOptions options)
    {
        this.options = options;
        this.jsonOptions = options.JsonSerializerOptions ?? new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
        this.logging = options.Logging;
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);
        this.client = this.CreateMongoClient(options);
        this.database = this.client.GetDatabase(options.DatabaseName);
        options.ResolveVersionJsonPaths(this.jsonOptions);
        options.ResolveVectorJsonPaths(this.jsonOptions);
        options.Mappings.ResolveVectorIndexKinds(VectorIndexKind.Hnsw);
        options.ResolveFullTextJsonPaths(this.jsonOptions);
        options.ResolveSpatialJsonPaths(this.jsonOptions);
        options.ResolveComputedJsonNames(this.jsonOptions);
        DocumentConfigurationValidator.Validate(options);
    }

    /// <summary>
    /// Builds the <see cref="IMongoClient"/> the store uses. The default honours a pre-configured
    /// <see cref="MongoDbDocumentStoreOptions.MongoClient"/> and otherwise constructs one from the
    /// connection string. Overridable so wire-compatible subclasses (e.g. Amazon DocumentDB) can inject
    /// their own <see cref="MongoClientSettings"/> — TLS, retryable-write toggles, and so on.
    /// </summary>
    protected virtual IMongoClient CreateMongoClient(MongoDbDocumentStoreOptions options)
        => options.MongoClient ?? new MongoClient(options.ConnectionString);

    public virtual bool SupportsVector => this.options.Mappings.VectorMappings.Count > 0;

    public void Dispose()
    {
        // IMongoClient is process-wide and pooled — only dispose if we own it.
        if (this.options.MongoClient == null && !this.DisposeSuppressed && this.client is IDisposable d)
            d.Dispose();
    }

    void Log(string message) => this.logging?.Invoke(message);

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);

    /// <summary>Everything the shared query base needs from this store, built once per root query. Computed
    /// properties are applied by the query itself after each find, so they are not wired in here.</summary>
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
            GetId = this.idCache.GetOrCreate(typeInfo).GetIdAsString,
            ComputedLookup = this.options.ResolveComputedLookup(typeof(T))
        };

    internal string ResolveTypeNameFor<T>() => this.ResolveTypeName<T>();

    internal string ResolveCollectionNameFor<T>() => this.ResolveCollectionName<T>();

    /// <summary>
    /// Whether <c>Query&lt;T&gt;().Join&lt;TRight&gt;(…)</c> is available. MongoDB runs a join as a correlated <c>$lookup</c>
    /// sub-pipeline; a wire-compatible engine without correlated sub-pipelines overrides this to <c>false</c>.
    /// </summary>
    public virtual bool SupportsJoins => true;

    string ResolveCollectionName<T>() => this.options.ResolveCollectionName(this.ResolveTypeName<T>());

    internal IMongoCollection<BsonDocument> GetCollection<T>()
        => this.database.GetCollection<BsonDocument>(this.ResolveCollectionName<T>());

    internal JsonSerializerOptions JsonOptions => this.jsonOptions;

    internal MongoDbDocumentStoreOptions Options => this.options;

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

    bool MongoStoredPassesFilters<T>(BsonDocument existing, JsonTypeInfo<T>? typeInfo) where T : class
    {
        if (this.options.ResolveQueryFilters(typeof(T)).Count == 0)
            return true;
        var doc = this.Materialize(existing, typeInfo);
        return doc != null && this.PassesGlobalFilters(doc);
    }


    internal JsonTypeInfo<T>? FindTypeInfo<T>(JsonTypeInfo<T>? provided)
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
    // The body never carries a DocumentMetadata property — the envelope's createdAt/updatedAt are its only copy.
    internal static string Serialize<T>(T value, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => MetadataSupport.StripFromBody(
            Shiny.DocumentDb.Internal.DocumentShapes.Serialize(value, typeInfo, options),
            MetadataSupport.For(typeInfo, options));

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    internal static T? Deserialize<T>(BsonDocument dataDoc, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
    {
        var json = dataDoc.ToJson(new MongoDB.Bson.IO.JsonWriterSettings { OutputMode = MongoDB.Bson.IO.JsonOutputMode.RelaxedExtendedJson });
        return Shiny.DocumentDb.Internal.DocumentShapes.Deserialize(json, typeInfo, options);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static string ResolvePropertyPath<T>(Expression<Func<T, object>> property, JsonSerializerOptions options, JsonTypeInfo<T>? typeInfo)
        => typeInfo != null
            ? IndexExpressionHelper.ResolveJsonPath(property, options, typeInfo)
            : IndexExpressionHelper.ResolveJsonPath(property, options);

    static string CompositeId(string typeName, string id) => $"{typeName}:{id}";

    async Task<string> GenerateIdAsync<T>(IdAccessor<T> accessor, string typeName, CancellationToken ct) where T : class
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
                var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);
                var cursor = await collection.Find(filter).Project(Builders<BsonDocument>.Projection.Include(MongoFields.DocId)).ToListAsync(ct).ConfigureAwait(false);
                long max = 0;
                foreach (var doc in cursor)
                {
                    var idStr = doc.GetValue(MongoFields.DocId).AsString;
                    if (long.TryParse(idStr, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) && v > max)
                        max = v;
                }
                return (max + 1).ToString(CultureInfo.InvariantCulture);

            case IdKind.Custom:
                return accessor.GenerateOrThrow();

            default:
                throw new InvalidOperationException($"Unsupported Id kind: {accessor.Kind}");
        }
    }

    static BsonDocument BuildEnvelope(string id, string typeName, string dataJson, DateTime now, DateTime? createdAt = null, DateTime? updatedAt = null)
    {
        return new BsonDocument
        {
            { MongoFields.Id, CompositeId(typeName, id) },
            { MongoFields.DocId, id },
            { MongoFields.TypeName, typeName },
            { MongoFields.Data, BsonDocument.Parse(dataJson) },
            { MongoFields.CreatedAt, createdAt ?? now },
            { MongoFields.UpdatedAt, updatedAt ?? now }
        };
    }

    DocumentMetadataAccessor? MetadataFor<T>(JsonTypeInfo<T>? typeInfo) => MetadataSupport.For(typeInfo, this.jsonOptions);

    /// <summary>
    /// Stamps a <see cref="DocumentMetadata"/> property on the instance the caller just wrote, with the exact
    /// (millisecond — BSON date precision) timestamp the write stored. <paramref name="createdAt"/> is passed only
    /// when the write knows it: an insert, or an update that read the live envelope first.
    /// </summary>
    void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTimeOffset now, DateTimeOffset? createdAt) where T : class
        => this.MetadataFor(typeInfo)?.StampWrite(document, now, createdAt);

    protected override InterceptorPipeline Interceptors => this.options.Interceptors;
    protected override DocumentMappingRegistry Mappings => this.options.Mappings;
    protected override IdAccessorCache IdCache => this.idCache;
    protected override JsonTypeInfo<T>? ResolveTypeInfo<T>(JsonTypeInfo<T>? provided) where T : class => this.FindTypeInfo(provided);
    protected override string ResolveDocumentTypeName<T>() where T : class => this.ResolveTypeName<T>();

    // ── IDocumentStore ──────────────────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        return new MongoDbDocumentQuery<T>(this, typeInfo);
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

        // An int / long id the store generates is max + 1, which a concurrent insert can take first — the insert is
        // then retried with a fresh id. A caller-supplied id that already exists is an error.
        var generated = accessor.IsDefaultId(document) && accessor.Kind is IdKind.Int or IdKind.Long;
        var id = await this.ResolveInsertIdAsync(write, accessor => this.GenerateIdAsync(accessor, typeName, cancellationToken)).ConfigureAwait(false);
        var preparedBlobs = this.PrepareBlobs(document);
        var collection = this.GetCollection<T>();
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        var now = MetadataSupport.UtcNowMilliseconds();

        string json;
        for (var attempt = 0; ; attempt++)
        {
            versionMapping?.SetVersion(document, 1);
            json = Serialize(document, typeInfo, this.jsonOptions);
            var envelope = BuildEnvelope(id, typeName, json, now.UtcDateTime);

            this.Log($"MongoDB INSERT into {this.ResolveCollectionName<T>()} Id={id}");
            // Blobs go first (a crash orphans bytes, never dangles metadata) — except under a store-generated id, which
            // is only known to be this document's once the insert lands; writing first could overwrite the blobs of
            // the concurrent document that took the same max + 1.
            if (!generated)
                await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            try
            {
                await collection.InsertOneAsync(envelope, cancellationToken: cancellationToken).ConfigureAwait(false);
                if (generated)
                    await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
                break;
            }
            catch (MongoWriteException ex) when (ex.WriteError?.Category == ServerErrorCategory.DuplicateKey)
            {
                var unique = this.MatchUniqueViolation<T>(ex, typeName, id);
                if (unique != null)
                    throw unique;
                if (!generated || attempt >= AutoIdMaxAttempts)
                    throw new InvalidOperationException($"A document of type '{typeName}' with Id '{id}' already exists.", ex);

                id = await this.GenerateIdAsync(accessor, typeName, cancellationToken).ConfigureAwait(false);
                accessor.SetId(document, id);
            }
        }
        this.StampWritten(document, typeInfo, now, now);
        await this.AppendHistoryAsync<T>(id, typeName, TemporalOperation.Inserted, json, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(document) ?? 1, cancellationToken).ConfigureAwait(false);
    }

    // Retries an int / long auto-id insert gets when a concurrent writer claimed the same max + 1.
    const int AutoIdMaxAttempts = 16;

    // Upper bound on read-merge-write retries when concurrent writers keep changing a document under an upsert.
    const int UpsertMaxAttempts = 16;

    public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_insert", typeof(T).Name, () => this.BatchInsertImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchInsertImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var versionMapping = this.options.ResolveVersionMapping(typeof(T));
        var collection = this.GetCollection<T>();

        var docList = documents as IReadOnlyList<T> ?? documents.ToList();
        if (docList.Count == 0)
            return 0;

        // Blob sidecars are written per document (with the single Insert's ordering and id-collision handling).
        if (this.BlobMappings<T>().Count > 0)
        {
            foreach (var document in docList)
                await this.Insert(document, typeInfo, cancellationToken).ConfigureAwait(false);
            return docList.Count;
        }

        // Per-doc BeforeWrite (before serialization).
        DocumentWriteContext[]? ctxs = null;
        if (this.HasPerDocInterceptors)
        {
            var mutable = docList.ToList();
            ctxs = await this.RunBeforeWriteBatchAsync(mutable, typeName, cancellationToken).ConfigureAwait(false);
            docList = mutable;
        }

        if (accessor.Kind == IdKind.String && docList.Any(d => accessor.IsDefaultId(d)))
            throw new InvalidOperationException(
                $"Insert requires a non-empty string Id on '{typeof(T).Name}'.");

        // Which documents get a store-generated int / long id — those are regenerated if a concurrent insert takes them.
        var generated = docList.Select(d => accessor.Kind is IdKind.Int or IdKind.Long && accessor.IsDefaultId(d)).ToArray();
        var envelopes = new BsonDocument[docList.Count];
        var history = new (string id, string json)[docList.Count];
        var now = MetadataSupport.UtcNowMilliseconds();

        async Task AssignAsync(int from)
        {
            long nextInt = -1;
            for (var i = from; i < docList.Count; i++)
            {
                var document = docList[i];
                string id;
                if (generated[i])
                {
                    nextInt = nextInt < 0
                        ? long.Parse(await this.GenerateIdAsync(accessor, typeName, cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture)
                        : nextInt + 1;
                    id = nextInt.ToString(CultureInfo.InvariantCulture);
                    accessor.SetId(document, id);
                }
                else if (accessor.IsDefaultId(document))
                {
                    id = await this.GenerateIdAsync(accessor, typeName, cancellationToken).ConfigureAwait(false);
                    accessor.SetId(document, id);
                }
                else
                {
                    id = accessor.GetIdAsString(document);
                }

                versionMapping?.SetVersion(document, 1);
                var json = Serialize(document, typeInfo, this.jsonOptions);
                envelopes[i] = BuildEnvelope(id, typeName, json, now.UtcDateTime);
                history[i] = (id, json);
            }
        }

        await AssignAsync(0).ConfigureAwait(false);
        this.Log($"MongoDB BATCH INSERT {envelopes.Length} docs into {this.ResolveCollectionName<T>()}");

        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        var start = 0;
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await collection.InsertManyAsync(envelopes.Skip(start), new InsertManyOptions { IsOrdered = true }, cancellationToken).ConfigureAwait(false);
                break;
            }
            catch (MongoBulkWriteException ex) when (ex.WriteErrors.Any(e => e.Category == ServerErrorCategory.DuplicateKey))
            {
                var unique = this.MatchUniqueViolation<T>(ex, typeName, null);
                if (unique != null)
                    throw unique;

                // Ordered: everything before the failing document landed. Only a store-generated id that a concurrent
                // insert took first is retried — regenerated from there on; anything else is a real duplicate.
                var failed = start + ex.WriteErrors.Min(e => e.Index);
                if (!generated[failed] || attempt >= AutoIdMaxAttempts)
                    throw new InvalidOperationException($"A document of type '{typeName}' has a duplicate Id in the batch.", ex);
                await AssignAsync(failed).ConfigureAwait(false);
                start = failed;
            }
        }

        for (var i = 0; i < history.Length; i++)
        {
            this.StampWritten(docList[i], typeInfo, now, now);
            await this.AppendHistoryAsync<T>(history[i].id, typeName, TemporalOperation.Inserted, history[i].json, cancellationToken).ConfigureAwait(false);
            if (ctxs != null)
                await this.RunAfterWriteAsync(ctxs[i], history[i].id, versionMapping?.GetVersion(docList[i]) ?? 1, cancellationToken).ConfigureAwait(false);
        }

        return envelopes.Length;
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

        var id = this.RequireDocumentId(write);
        var collection = this.GetCollection<T>();
        var compositeId = CompositeId(typeName, id);

        var existingFilter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId);
        var existing = await collection.Find(existingFilter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");

        if (!this.MongoStoredPassesFilters<T>(existing, typeInfo))
            throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");

        var updateFilter = existingFilter;
        var expectedVersion = 0;
        if (versionMapping != null)
        {
            expectedVersion = versionMapping.GetVersion(document);
            var storedVersion = ReadVersion(existing[MongoFields.Data].AsBsonDocument, versionMapping.JsonPath);
            if (storedVersion != expectedVersion)
                throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);
            versionMapping.SetVersion(document, expectedVersion + 1);

            // Push the expected version into the filter so the swap is atomic server-side: if another
            // writer bumps the version between the read above and this update, MatchedCount comes back 0.
            updateFilter = Builders<BsonDocument>.Filter.And(
                existingFilter,
                Builders<BsonDocument>.Filter.Eq($"{MongoFields.Data}.{versionMapping.JsonPath}", expectedVersion));
        }

        var preparedBlobs = this.PrepareBlobs(document);
        var json = Serialize(document, typeInfo, this.jsonOptions);
        var now = MetadataSupport.UtcNowMilliseconds();
        var update = Builders<BsonDocument>.Update
            .Set(MongoFields.Data, BsonDocument.Parse(json))
            .Set(MongoFields.UpdatedAt, now.UtcDateTime);

        this.Log($"MongoDB UPDATE {this.ResolveCollectionName<T>()} Id={id}");
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
        UpdateResult result;
        try
        {
            result = await collection.UpdateOneAsync(updateFilter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, id) is { } unique)
        {
            throw unique;
        }
        if (versionMapping != null && result.MatchedCount == 0)
            throw new ConcurrencyException(typeName, id, expectedVersion);
        // The live envelope was read above, so its createdAt is known — the update never changes it.
        this.StampWritten(document, typeInfo, now, ReadBsonTimestamp(existing, MongoFields.CreatedAt));
        await this.AppendHistoryAsync<T>(id, typeName, TemporalOperation.Updated, json, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(document), cancellationToken).ConfigureAwait(false);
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
        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, CompositeId(typeName, id));
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        var callerVersion = versionMapping?.GetVersion(patch) ?? 0;

        // Read-merge-write as a compare-and-set: the merged body replaces the stored one only while the stored body is
        // still the one the merge was computed from, so a concurrent write makes this attempt miss and the merge is
        // redone on the new body. A concurrent first insert of the same id collides on _id and is retried as a merge.
        for (var attempt = 0; ; attempt++)
        {
            versionMapping?.SetVersion(patch, callerVersion);
            var existing = await collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
            var now = MetadataSupport.UtcNowMilliseconds();
            var written = existing == null
                ? await this.TryUpsertInsertAsync(collection, patch, typeInfo, versionMapping, id, typeName, now, preparedBlobs, cancellationToken).ConfigureAwait(false)
                : await this.TryUpsertMergeAsync(collection, filter, existing, patch, typeInfo, versionMapping, callerVersion, id, typeName, now, preparedBlobs, cancellationToken).ConfigureAwait(false);

            if (written)
            {
                this.StampWritten(patch, typeInfo, now, existing == null ? now : ReadBsonTimestamp(existing, MongoFields.CreatedAt));
                await this.AppendHistoryAsync<T>(id, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
                await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(patch), cancellationToken).ConfigureAwait(false);
                return;
            }

            if (attempt >= UpsertMaxAttempts)
            {
                versionMapping?.SetVersion(patch, callerVersion);
                throw new InvalidOperationException(
                    $"Document '{id}' of type '{typeName}' kept changing while it was being upserted. Retry the write.");
            }
        }
    }

    // The insert half of an upsert. False when a concurrent writer inserted the same id first (retry as a merge).
    async Task<bool> TryUpsertInsertAsync<T>(
        IMongoCollection<BsonDocument> collection,
        T patch,
        JsonTypeInfo<T>? typeInfo,
        VersionMapping? versionMapping,
        string id,
        string typeName,
        DateTimeOffset now,
        IReadOnlyList<PreparedBlobRow> preparedBlobs,
        CancellationToken ct) where T : class
    {
        versionMapping?.SetVersion(patch, 1);
        var patchJson = this.StripMergePatch<T>(Serialize(patch, typeInfo, this.jsonOptions));
        var envelope = BuildEnvelope(id, typeName, patchJson, now.UtcDateTime);
        this.Log($"MongoDB UPSERT (insert) {this.ResolveCollectionName<T>()} Id={id}");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, ct).ConfigureAwait(false);
        try
        {
            await collection.InsertOneAsync(envelope, cancellationToken: ct).ConfigureAwait(false);
            return true;
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, id) is { } unique)
        {
            throw unique;
        }
        catch (MongoWriteException ex) when (ex.WriteError?.Category == ServerErrorCategory.DuplicateKey)
        {
            return false;
        }
    }

    // The merge half of an upsert, conditional on the stored body still being the one read. False when it changed.
    async Task<bool> TryUpsertMergeAsync<T>(
        IMongoCollection<BsonDocument> collection,
        FilterDefinition<BsonDocument> filter,
        BsonDocument existing,
        T patch,
        JsonTypeInfo<T>? typeInfo,
        VersionMapping? versionMapping,
        int callerVersion,
        string id,
        string typeName,
        DateTimeOffset now,
        IReadOnlyList<PreparedBlobRow> preparedBlobs,
        CancellationToken ct) where T : class
    {
        var storedData = existing[MongoFields.Data].AsBsonDocument;
        if (versionMapping != null)
        {
            var storedVersion = ReadVersion(storedData, versionMapping.JsonPath);
            // A blind upsert (version 0) merges onto whatever version is stored; a versioned one must match it.
            if (callerVersion > 0 && storedVersion != callerVersion)
                throw new ConcurrencyException(typeName, id, callerVersion, storedVersion);
            versionMapping.SetVersion(patch, storedVersion + 1);
        }

        var patchJson = this.StripMergePatch<T>(Serialize(patch, typeInfo, this.jsonOptions));
        var merged = MergeJson(storedData.ToJson(), patchJson);
        var update = Builders<BsonDocument>.Update
            .Set(MongoFields.Data, BsonDocument.Parse(merged))
            .Set(MongoFields.UpdatedAt, now.UtcDateTime);
        var guarded = Builders<BsonDocument>.Filter.And(filter, Builders<BsonDocument>.Filter.Eq(MongoFields.Data, storedData));

        this.Log($"MongoDB UPSERT (merge) {this.ResolveCollectionName<T>()} Id={id}");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, ct).ConfigureAwait(false);
        try
        {
            var result = await collection.UpdateOneAsync(guarded, update, cancellationToken: ct).ConfigureAwait(false);
            return result.MatchedCount == 1;
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, id) is { } unique)
        {
            throw unique;
        }
    }

    // A type is eligible for the bulk-write fast path only when none of the per-document concerns apply —
    // version guards, temporal history, query filters, tenant scoping, per-doc interceptors, or blob sidecars (which
    // the single-doc paths write, prune and cascade-delete). Anything else loops the single-doc method (the proven
    // per-doc path) instead.
    bool MongoBatchEligible(Type documentType)
        => this.options.ResolveVersionMapping(documentType) == null
        && this.options.ResolveTemporalMapping(documentType) == null
        && this.options.ResolveQueryFilters(documentType).Count == 0
        && this.options.ResolveBlobMappings(documentType).Count == 0
        && !this.options.Interceptors.HasPerDoc;

    public Task<int> BatchUpsert<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_upsert", typeof(T).Name, () => this.BatchUpsertImpl(patches, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchUpsertImpl<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var list = patches as IReadOnlyList<T> ?? patches.ToList();
        if (list.Count == 0)
            return 0;

        if (!this.MongoBatchEligible(typeof(T)))
        {
            foreach (var patch in list)
                await this.Upsert(patch, typeInfo, cancellationToken).ConfigureAwait(false);
            return list.Count;
        }

        foreach (var patch in list)
            if (accessor.IsDefaultId(patch))
                throw new InvalidOperationException(
                    $"Upsert requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling BatchUpsert.");

        var collection = this.GetCollection<T>();
        var now = MetadataSupport.UtcNowMilliseconds();

        // Read the existing rows once so the RFC 7396 deep merge can be applied client-side.
        var compositeIds = new List<string>(list.Count);
        foreach (var patch in list)
            compositeIds.Add(CompositeId(typeName, accessor.GetIdAsString(patch)));
        var existingDocs = await collection
            .Find(Builders<BsonDocument>.Filter.In(MongoFields.Id, compositeIds))
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);
        var existingById = new Dictionary<string, BsonDocument>(existingDocs.Count);
        foreach (var d in existingDocs)
            existingById[d[MongoFields.Id].AsString] = d;

        // Patches are folded per id in order — a repeated id merges each patch onto the previous result, so the batch
        // writes one model per document (two inserts of one id would collide; two updates from one snapshot would
        // drop the earlier patch).
        var bodies = new Dictionary<string, string>(StringComparer.Ordinal);
        var order = new List<string>();
        var createdAts = new DateTimeOffset?[list.Count];
        for (var i = 0; i < list.Count; i++)
        {
            var compositeId = CompositeId(typeName, accessor.GetIdAsString(list[i]));
            var patchJson = this.StripMergePatch<T>(Serialize(list[i], typeInfo, this.jsonOptions));
            existingById.TryGetValue(compositeId, out var existing);
            if (bodies.TryGetValue(compositeId, out var body))
                bodies[compositeId] = MergeJson(body, patchJson);
            else
            {
                order.Add(compositeId);
                bodies[compositeId] = existing == null ? patchJson : MergeJson(existing[MongoFields.Data].AsBsonDocument.ToJson(), patchJson);
            }
            createdAts[i] = existing == null ? now : ReadBsonTimestamp(existing, MongoFields.CreatedAt);
        }

        var models = new List<WriteModel<BsonDocument>>(order.Count);
        foreach (var compositeId in order)
        {
            var body = bodies[compositeId];
            if (existingById.ContainsKey(compositeId))
            {
                var update = Builders<BsonDocument>.Update
                    .Set(MongoFields.Data, BsonDocument.Parse(body))
                    .Set(MongoFields.UpdatedAt, now.UtcDateTime);
                models.Add(new UpdateOneModel<BsonDocument>(Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId), update));
            }
            else
            {
                models.Add(new InsertOneModel<BsonDocument>(BuildEnvelope(compositeId[(typeName.Length + 1)..], typeName, body, now.UtcDateTime)));
            }
        }

        this.Log($"MongoDB BATCH UPSERT {this.ResolveCollectionName<T>()} ({models.Count})");
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        try
        {
            await collection.BulkWriteAsync(models, new BulkWriteOptions { IsOrdered = true }, cancellationToken).ConfigureAwait(false);
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, null) is { } unique)
        {
            throw unique;
        }
        for (var i = 0; i < list.Count; i++)
            this.StampWritten(list[i], typeInfo, now, createdAts[i]);
        return list.Count;
    }

    public Task<int> BatchUpdate<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_update", typeof(T).Name, () => this.BatchUpdateImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchUpdateImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var list = documents as IReadOnlyList<T> ?? documents.ToList();
        if (list.Count == 0)
            return 0;

        if (!this.MongoBatchEligible(typeof(T)))
        {
            foreach (var document in list)
                await this.Update(document, typeInfo, cancellationToken).ConfigureAwait(false);
            return list.Count;
        }

        var collection = this.GetCollection<T>();
        var now = MetadataSupport.UtcNowMilliseconds();
        var models = new List<WriteModel<BsonDocument>>(list.Count);
        foreach (var document in list)
        {
            if (accessor.IsDefaultId(document))
                throw new InvalidOperationException(
                    $"Update requires a non-default Id on the document. " +
                    $"Set the Id property on '{typeof(T).Name}' before calling BatchUpdate.");

            var id = accessor.GetIdAsString(document);
            var json = Serialize(document, typeInfo, this.jsonOptions);
            var update = Builders<BsonDocument>.Update
                .Set(MongoFields.Data, BsonDocument.Parse(json))
                .Set(MongoFields.UpdatedAt, now.UtcDateTime);
            models.Add(new UpdateOneModel<BsonDocument>(Builders<BsonDocument>.Filter.Eq(MongoFields.Id, CompositeId(typeName, id)), update));
        }

        this.Log($"MongoDB BATCH UPDATE {this.ResolveCollectionName<T>()} ({models.Count})");
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        BulkWriteResult<BsonDocument> result;
        try
        {
            result = await collection.BulkWriteAsync(models, new BulkWriteOptions { IsOrdered = true }, cancellationToken).ConfigureAwait(false);
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, null) is { } unique)
        {
            throw unique;
        }
        if (result.MatchedCount != list.Count)
            throw new InvalidOperationException(
                $"BatchUpdate matched {result.MatchedCount} of {list.Count} documents of type '{typeName}'; some Ids were not found.");
        // The bulk update never read the rows, so createdAt is left as the caller had it.
        foreach (var document in list)
            this.StampWritten(document, typeInfo, now, null);
        return list.Count;
    }

    public Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_remove", typeof(T).Name, () => this.BatchRemoveImpl<T>(ids, cancellationToken), r => r);

    async Task<int> BatchRemoveImpl<T>(IEnumerable<object> ids, CancellationToken cancellationToken) where T : class
    {
        var accessor = this.idCache.GetOrCreate<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var idList = ids as IReadOnlyList<object> ?? ids.ToList();
        if (idList.Count == 0)
            return 0;

        if (!this.MongoBatchEligible(typeof(T)))
        {
            var removed = 0;
            foreach (var id in idList)
                if (await this.Remove<T>(id, cancellationToken).ConfigureAwait(false))
                    removed++;
            return removed;
        }

        var collection = this.GetCollection<T>();
        var compositeIds = new List<string>(idList.Count);
        foreach (var id in idList)
            compositeIds.Add(CompositeId(typeName, accessor.ResolveId(id)));
        this.Log($"MongoDB BATCH DELETE {this.ResolveCollectionName<T>()} ({compositeIds.Count})");
        var result = await collection
            .DeleteManyAsync(Builders<BsonDocument>.Filter.In(MongoFields.Id, compositeIds), cancellationToken)
            .ConfigureAwait(false);
        return (int)result.DeletedCount;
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
        var collection = this.GetCollection<T>();
        var compositeId = CompositeId(typeName, resolvedId);

        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId);
        var existingForFilters = await collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (existingForFilters == null || !this.MongoStoredPassesFilters<T>(existingForFilters, typeInfo))
            return false;
        var jsonValue = value == null ? null : JsonSerializer.Serialize(value, this.jsonOptions);
        var bsonValue = ConvertJsonToBson(jsonValue);

        var update = Builders<BsonDocument>.Update
            .Set($"{MongoFields.Data}.{jsonPath}", bsonValue)
            .Set(MongoFields.UpdatedAt, MetadataSupport.UtcNowMilliseconds().UtcDateTime);

        this.Log($"MongoDB SET PROPERTY {this.ResolveCollectionName<T>()} Id={resolvedId} Path={jsonPath}");
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        UpdateResult result;
        try
        {
            result = await collection.UpdateOneAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, resolvedId) is { } unique)
        {
            throw unique;
        }
        if (result.MatchedCount == 0)
            return false;
        await this.AppendHistoryAsync<T>(resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
        return true;
    }

    public Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove_property", typeof(T).Name, () => this.RemovePropertyImpl(id, property, jsonTypeInfo, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemovePropertyImpl<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = CompositeId(typeName, resolvedId);

        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId);
        var existingForFilters = await collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (existingForFilters == null || !this.MongoStoredPassesFilters<T>(existingForFilters, typeInfo))
            return false;
        var update = Builders<BsonDocument>.Update
            .Unset($"{MongoFields.Data}.{jsonPath}")
            .Set(MongoFields.UpdatedAt, MetadataSupport.UtcNowMilliseconds().UtcDateTime);

        this.Log($"MongoDB REMOVE PROPERTY {this.ResolveCollectionName<T>()} Id={resolvedId} Path={jsonPath}");
        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        UpdateResult result;
        try
        {
            result = await collection.UpdateOneAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, resolvedId) is { } unique)
        {
            throw unique;
        }
        if (result.MatchedCount == 0)
            return false;
        await this.AppendHistoryAsync<T>(resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
        return true;
    }

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = CompositeId(typeName, resolvedId);

        this.Log($"MongoDB GET {this.ResolveCollectionName<T>()} Id={resolvedId}");
        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId);
        var doc = await collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (doc == null)
            return null;

        var deserialized = this.Materialize(doc, typeInfo);
        if (deserialized != null && !this.PassesGlobalFilters(deserialized))
            return null;
        return deserialized;
    }

    public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get_diff", typeof(T).Name, () => this.GetDiffImpl(id, modified, jsonTypeInfo, cancellationToken));

    async Task<JsonPatchDocument<T>?> GetDiffImpl<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = CompositeId(typeName, resolvedId);

        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId);
        var doc = await collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (doc == null || !this.MongoStoredPassesFilters<T>(doc, typeInfo))
            return null;

        var originalJson = doc[MongoFields.Data].AsBsonDocument.ToJson(new MongoDB.Bson.IO.JsonWriterSettings { OutputMode = MongoDB.Bson.IO.JsonOutputMode.RelaxedExtendedJson });
        var modifiedJson = Serialize(modified, typeInfo, this.jsonOptions);
        return JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
    }

    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("MongoDB does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("MongoDB does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    async Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        if (!string.IsNullOrWhiteSpace(whereClause))
            throw new NotSupportedException("MongoDB does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);

        this.Log($"MongoDB COUNT {this.ResolveCollectionName<T>()}");
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;
        if (!hasFilters)
        {
            var count = await collection.CountDocumentsAsync(filter, cancellationToken: cancellationToken).ConfigureAwait(false);
            return (int)count;
        }
        var docs = await collection.Find(filter).ToListAsync(cancellationToken).ConfigureAwait(false);
        var matched = 0;
        foreach (var d in docs)
            if (this.MongoStoredPassesFilters<T>(d, null))
                matched++;
        return matched;
    }

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var compositeId = CompositeId(typeName, resolvedId);

        var write = await this.BeginWriteAsync<T>(DocumentOperation.Delete, null, id, null, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return write.CancelResult;

        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, compositeId);
        var existing = await collection.Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (existing == null || !this.MongoStoredPassesFilters<T>(existing, null))
            return false;
        this.Log($"MongoDB DELETE {this.ResolveCollectionName<T>()} Id={resolvedId}");
        var result = await collection.DeleteOneAsync(filter, cancellationToken).ConfigureAwait(false);
        if (result.DeletedCount == 0)
            return false;
        await this.DeleteBlobsAsync<T>(resolvedId, typeName, cancellationToken).ConfigureAwait(false);
        await this.AppendHistoryAsync<T>(resolvedId, typeName, TemporalOperation.Removed, null, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, null, cancellationToken).ConfigureAwait(false);
        return true;
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        this.Log($"MongoDB CLEAR {this.ResolveCollectionName<T>()}");
        int deleted;
        if (!hasFilters)
        {
            var result = await collection.DeleteManyAsync(filter, cancellationToken).ConfigureAwait(false);
            deleted = (int)result.DeletedCount;
        }
        else
        {
            var docs = await collection.Find(filter).ToListAsync(cancellationToken).ConfigureAwait(false);
            deleted = 0;
            foreach (var d in docs)
            {
                if (this.MongoStoredPassesFilters<T>(d, null))
                {
                    var idFilter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, d[MongoFields.Id]);
                    var r = await collection.DeleteOneAsync(idFilter, cancellationToken).ConfigureAwait(false);
                    deleted += (int)r.DeletedCount;
                }
            }
        }
        await this.RunAfterBulkAsync(bulkCtx, deleted, cancellationToken).ConfigureAwait(false);
        return deleted;
    }

    /// <inheritdoc />

    /// <summary>
    /// False: a unit of work here is <b>compensating</b>, not a replica-set transaction (see
    /// <see cref="RunUnitAsyncImpl"/>). Compensation undoes the inserts of a unit whose later work threw, but a
    /// process that dies mid-unit runs no compensation at all — which is exactly the dual-write window an
    /// outbox exists to close, so the outbox is gated out here rather than shipped with a promise that holds
    /// only on the happy path.
    /// </summary>
    public virtual bool SupportsTransactions => false;

    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.Tracker.Track("transaction", "(transaction)", () => this.RunUnitAsyncImpl(work, cancellationToken));

    async Task RunUnitAsyncImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        // MongoDB's atomic transactions require a replica set. To keep behaviour consistent with
        // a single-node deployment we fall back to a compensating pattern (matching the CosmosDB
        // provider): inserts are tracked and deleted on failure. Updates/removes inside the
        // unit are NOT compensated.
        var tx = new MongoDbCompensatingStore(this);
        try
        {
            await work(tx, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await tx.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    public virtual Task<IReadOnlyList<VectorResult<T>>> NearestVectors<T>(
        ReadOnlyMemory<float> query,
        int k,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("nearest_vectors", typeof(T).Name, () => this.NearestVectorsImpl(query, k, filter, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<VectorResult<T>>> NearestVectorsImpl<T>(
        ReadOnlyMemory<float> query,
        int k,
        Expression<Func<T, bool>>? filter,
        CancellationToken cancellationToken) where T : class
    {
        var mapping = this.options.ResolveVectorMapping(typeof(T))
            ?? throw new NotSupportedException(
                $"No vector property mapped for type '{typeof(T).Name}'. Call MapVectorProperty<{typeof(T).Name}>() in options.");

        if (query.Length != mapping.Dimensions)
            throw new ArgumentException(
                $"Query vector has {query.Length} dimensions; mapping expects {mapping.Dimensions}.", nameof(query));

        if (k <= 0)
            throw new ArgumentOutOfRangeException(nameof(k));

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();

        // numCandidates default heuristic for Atlas Vector Search: 10 * k.
        var numCandidates = 10 * k;
        if (mapping.IndexOptions.ProviderHints.TryGetValue("atlas.numCandidates", out var hint) && hint is int n)
            numCandidates = Math.Max(k, n);

        // Atlas Search index name — convention "vector_index_{type}", overridable via hint.
        var indexName = mapping.IndexOptions.ProviderHints.TryGetValue("atlas.indexName", out var nm) && nm is string s
            ? s
            : $"vector_index_{typeName}";

        // Build the queryVector as an array literal in the $vectorSearch stage.
        var qv = new BsonArray();
        var span = query.Span;
        for (var i = 0; i < span.Length; i++) qv.Add(span[i]);

        // Pre-filter: typeName match plus optional user filter.
        var filterDoc = new BsonDocument { { MongoFields.TypeName, typeName } };
        // (User filter expressions are not translated to MongoDB native filter language here;
        // they are post-applied to results to keep parity with the contract.)

        var vectorSearch = new BsonDocument
        {
            { "$vectorSearch", new BsonDocument
                {
                    { "index", indexName },
                    { "path", $"{MongoFields.Data}.{mapping.JsonPath}" },
                    { "queryVector", qv },
                    { "numCandidates", numCandidates },
                    // When a user predicate is post-applied, fetch a wider slice so the post-filter doesn't
                    // truncate below k; results are trimmed to k after filtering.
                    { "limit", filter != null ? numCandidates : k },
                    { "filter", filterDoc }
                }
            }
        };

        var projection = new BsonDocument
        {
            { "$project", new BsonDocument
                {
                    { MongoFields.Data, $"${MongoFields.Data}" },
                    { MongoFields.CreatedAt, $"${MongoFields.CreatedAt}" },
                    { MongoFields.UpdatedAt, $"${MongoFields.UpdatedAt}" },
                    { "score", new BsonDocument("$meta", "vectorSearchScore") }
                }
            }
        };

        var pipeline = new BsonDocument[] { vectorSearch, projection };
        var pipelineDef = PipelineDefinition<BsonDocument, BsonDocument>.Create(pipeline);

        this.Log("$vectorSearch on " + collection.CollectionNamespace.CollectionName);

        List<BsonDocument> rows;
        try
        {
            rows = await collection.Aggregate(pipelineDef).ToListAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (MongoCommandException ex) when (ex.Code == 31082 /* UnsupportedFormat */ || ex.Message.Contains("$vectorSearch"))
        {
            throw new NotSupportedException(
                "MongoDB $vectorSearch is only available on Atlas Vector Search. " +
                "On-prem MongoDB does not support vector queries.",
                ex);
        }

        Func<T, bool>? postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);
        var results = new List<VectorResult<T>>(rows.Count);
        foreach (var row in rows)
        {
            if (!row.Contains("data") || row["data"].BsonType != BsonType.Document)
                continue;
            var doc = this.Materialize(row, typeInfo);
            if (doc == null) continue;
            if (postFilter != null && !postFilter(doc)) continue;
            var score = row.TryGetValue("score", out var sv) && sv.IsNumeric ? (float)sv.ToDouble() : float.NaN;
            results.Add(new VectorResult<T> { Document = doc, Score = score });
        }
        // Trim the widened, post-filtered candidate set back to the requested k (rows are nearest-first).
        if (filter != null && results.Count > k)
            results = results.GetRange(0, k);
        return results;
    }

    // ── Full-text search (MongoDB $text index + textScore) ───────────────

    public virtual bool SupportsFullText => this.options.Mappings.FullTextMappings.Count > 0;

    // MongoDB allows one text index per collection, and several document types can share a collection (the default
    // "documents" one). The index therefore covers the union of every full-text-mapped field of every type stored in
    // the collection — $text is scoped to the queried type by the typeName match alongside it. When the existing text
    // index is missing a field (another type, or a mapping added later) it is dropped and rebuilt over the union of
    // its fields and ours, so a store never removes the fields another store relies on.
    async Task EnsureTextIndexAsync(IMongoCollection<BsonDocument> collection, CancellationToken ct)
    {
        var collectionName = collection.CollectionNamespace.CollectionName;
        var wanted = new SortedSet<string>(
            this.options.Mappings.FullTextMappings.Values
                .Where(m => this.options.ResolveCollectionName(TypeNameResolver.Resolve(m.DocumentType, this.options.TypeNameResolution)) == collectionName)
                .SelectMany(m => m.JsonPaths)
                .Select(p => $"{MongoFields.Data}.{p}"),
            StringComparer.Ordinal);
        var cacheKey = string.Join("|", wanted);
        if (this.ftsIndexed.TryGetValue(collection.CollectionNamespace.FullName, out var ensured) && ensured == cacheKey)
            return;

        for (var attempt = 0; ; attempt++)
        {
            var (existingName, existingFields) = await FindTextIndexAsync(collection, ct).ConfigureAwait(false);
            if (existingName != null && wanted.IsSubsetOf(existingFields))
            {
                this.ftsIndexed[collection.CollectionNamespace.FullName] = cacheKey;
                return;
            }

            var keys = new BsonDocument();
            foreach (var field in wanted.Union(existingFields).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
                keys[field] = "text";

            try
            {
                if (existingName != null)
                    await collection.Indexes.DropOneAsync(existingName, ct).ConfigureAwait(false);
                await collection.Indexes.CreateOneAsync(
                    new CreateIndexModel<BsonDocument>(keys, new CreateIndexOptions { Name = "fts_text" }),
                    cancellationToken: ct).ConfigureAwait(false);
                this.ftsIndexed[collection.CollectionNamespace.FullName] = cacheKey;
                return;
            }
            // Another writer changed the collection's text index in between (IndexNotFound on the drop,
            // IndexOptionsConflict / IndexKeySpecsConflict / IndexAlreadyExists on the create) — re-read and retry.
            catch (MongoCommandException ex) when (ex.Code is 27 or 68 or 85 or 86 && attempt < 3)
            {
                this.Log($"MongoDB text index on {collectionName} changed concurrently; retrying ({ex.CodeName}).");
            }
        }
    }

    // The collection's text index (there is at most one) and the fields it covers, from its weights document.
    static async Task<(string? Name, IReadOnlyCollection<string> Fields)> FindTextIndexAsync(IMongoCollection<BsonDocument> collection, CancellationToken ct)
    {
        using var cursor = await collection.Indexes.ListAsync(ct).ConfigureAwait(false);
        var indexes = await cursor.ToListAsync(ct).ConfigureAwait(false);
        var text = indexes.FirstOrDefault(i => i.TryGetValue("key", out var key) && key.AsBsonDocument.Contains("_fts"));
        if (text == null)
            return (null, []);

        var fields = text.TryGetValue("weights", out var weights)
            ? weights.AsBsonDocument.Names.ToList()
            : [];
        return (text["name"].AsString, fields);
    }

    public virtual Task<IReadOnlyList<FullTextResult<T>>> FullTextSearch<T>(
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
            ?? throw new NotSupportedException(
                $"No full-text property mapped for type '{typeof(T).Name}'. Call MapFullTextProperty<{typeof(T).Name}>() in options.");
        ArgumentException.ThrowIfNullOrEmpty(searchText);
        if (maxResults <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxResults));

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        await this.EnsureTextIndexAsync(collection, cancellationToken).ConfigureAwait(false);

        // A user filter narrows results post-rank; over-fetch so it doesn't starve the top-N.
        var fetch = filter == null ? maxResults : maxResults * 4;

        var match = new BsonDocument
        {
            { MongoFields.TypeName, typeName },
            { "$text", new BsonDocument("$search", searchText) }
        };
        var pipeline = new BsonDocument[]
        {
            new("$match", match),
            new("$addFields", new BsonDocument("_score", new BsonDocument("$meta", "textScore"))),
            new("$sort", new BsonDocument("_score", -1)),
            new("$limit", fetch),
            new("$project", new BsonDocument
            {
                { MongoFields.Data, $"${MongoFields.Data}" },
                { MongoFields.CreatedAt, $"${MongoFields.CreatedAt}" },
                { MongoFields.UpdatedAt, $"${MongoFields.UpdatedAt}" },
                { "score", "$_score" }
            })
        };
        var pipelineDef = PipelineDefinition<BsonDocument, BsonDocument>.Create(pipeline);

        this.Log("$text search on " + collection.CollectionNamespace.CollectionName);
        var rows = await collection.Aggregate(pipelineDef).ToListAsync(cancellationToken).ConfigureAwait(false);

        var postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);
        var results = new List<FullTextResult<T>>(rows.Count);
        foreach (var row in rows)
        {
            if (!row.Contains("data") || row["data"].BsonType != BsonType.Document)
                continue;
            var doc = this.Materialize(row, typeInfo);
            if (doc == null) continue;
            if (postFilter != null && !postFilter(doc)) continue;
            var score = row.TryGetValue("score", out var sv) && sv.IsNumeric ? sv.ToDouble() : double.NaN;
            results.Add(new FullTextResult<T> { Document = doc, Score = score });
            if (results.Count >= maxResults) break;
        }
        return results;
    }

    // ── Internal helpers used by MongoDbDocumentQuery ───────────────────

    internal async Task<IReadOnlyList<T>> ExecuteFindAsync<T>(
        FilterDefinition<BsonDocument> filter,
        SortDefinition<BsonDocument>? sort,
        int? skip,
        int? limit,
        JsonTypeInfo<T>? typeInfo,
        CancellationToken ct) where T : class
    {
        var collection = this.GetCollection<T>();
        var typeName = this.ResolveTypeName<T>();

        // Ensure the 2dsphere index (cached) so a DocumentFunctions spatial predicate in a LINQ Where is
        // index-served from the first call, not just after a dedicated store.Geo* method has run.
        var spatialMapping = this.options.ResolveSpatialMapping(typeof(T));
        if (spatialMapping != null)
            await this.EnsureGeoIndexAsync(collection, spatialMapping, ct).ConfigureAwait(false);

        var typeFilter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);
        var combined = Builders<BsonDocument>.Filter.And(typeFilter, filter);

        var find = collection.Find(combined);
        if (sort != null) find = find.Sort(sort);
        if (skip.HasValue) find = find.Skip(skip.Value);
        if (limit.HasValue) find = find.Limit(limit.Value);

        var docs = await find.ToListAsync(ct).ConfigureAwait(false);
        var results = new List<T>(docs.Count);
        foreach (var doc in docs)
        {
            var item = this.Materialize(doc, typeInfo);
            if (item != null)
                results.Add(item);
        }
        return results;
    }

    internal async Task<long> ExecuteCountAsync<T>(FilterDefinition<BsonDocument> filter, CancellationToken ct) where T : class
    {
        var collection = this.GetCollection<T>();
        var typeName = this.ResolveTypeName<T>();
        var typeFilter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);
        var combined = Builders<BsonDocument>.Filter.And(typeFilter, filter);
        return await collection.CountDocumentsAsync(combined, cancellationToken: ct).ConfigureAwait(false);
    }

    internal async Task<int> ExecuteDeleteAsync<T>(FilterDefinition<BsonDocument> filter, CancellationToken ct) where T : class
    {
        var collection = this.GetCollection<T>();
        var typeName = this.ResolveTypeName<T>();
        var typeFilter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);
        var combined = Builders<BsonDocument>.Filter.And(typeFilter, filter);
        var result = await collection.DeleteManyAsync(combined, ct).ConfigureAwait(false);
        return (int)result.DeletedCount;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "The field-update value is a scalar in every supported usage (string/number/bool/date/Guid/enum), "
                      + "all of which have built-in converters. A complex object here is not trim-safe — the relational "
                      + "providers funnel the same value through DocumentStore.ToJsonLiteral, which is scalar-only; "
                      + "unifying Mongo/Cosmos onto it would change enum and complex-value formatting, so it is tracked "
                      + "separately rather than folded into an AOT fix.")]
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "Same scalar-value path; see the IL2026 justification.")]
    // Every assignment goes into one $set, so a multi-property ExecuteUpdate is a single UpdateMany.
    internal async Task<int> ExecuteUpdatePropertiesAsync<T>(
        FilterDefinition<BsonDocument> filter,
        IReadOnlyList<(string JsonPath, object? Value)> assignments,
        CancellationToken ct) where T : class
    {
        var collection = this.GetCollection<T>();
        var typeName = this.ResolveTypeName<T>();
        var typeFilter = Builders<BsonDocument>.Filter.Eq(MongoFields.TypeName, typeName);
        var combined = Builders<BsonDocument>.Filter.And(typeFilter, filter);

        var hasOperations = assignments.Any(a => a.Value is DocumentUpdateOperation);
        var update = this.SupportsUpdatePipeline && hasOperations
            ? this.BuildPipelineUpdate(assignments)
            : this.BuildOperatorUpdate(assignments);

        await this.EnsureUniqueIndexesAsync<T>(collection).ConfigureAwait(false);
        try
        {
            if (hasOperations && !this.SupportsUpdatePipeline)
                await this.NormalizeNullOperandsAsync(collection, combined, assignments, ct).ConfigureAwait(false);

            var result = await collection
                .UpdateManyAsync(combined, update, cancellationToken: ct)
                .ConfigureAwait(false);
            return (int)result.MatchedCount;
        }
        catch (MongoException ex) when (this.MatchUniqueViolation<T>(ex, typeName, null) is { } unique)
        {
            throw unique;
        }
    }

    /// <summary>
    /// True when the server accepts an aggregation pipeline as an update (MongoDB 4.2+). An increment is written as a
    /// pipeline <c>$add</c> over <c>$ifNull</c> there, so a stored JSON <c>null</c> counts as zero the way it does on
    /// every other provider — a plain <c>$inc</c> rejects a null field. Amazon DocumentDB turns it off and uses
    /// <c>$inc</c>.
    /// </summary>
    protected virtual bool SupportsUpdatePipeline => true;

    // Classic update operators: $set / $inc / $unset / $push / $pull / $addToSet, all in one UpdateMany.
    UpdateDefinition<BsonDocument> BuildOperatorUpdate(IReadOnlyList<(string JsonPath, object? Value)> assignments)
    {
        var updates = new List<UpdateDefinition<BsonDocument>>(assignments.Count + 1);
        foreach (var (jsonPath, value) in assignments)
        {
            var field = $"{MongoFields.Data}.{jsonPath}";
            updates.Add(value switch
            {
                DocumentUpdateOperation { Kind: DocumentUpdateKind.Increment } op => Builders<BsonDocument>.Update.Inc(field, this.OperandToBson(op.Operand)),
                DocumentUpdateOperation { Kind: DocumentUpdateKind.Unset } => Builders<BsonDocument>.Update.Unset(field),
                DocumentUpdateOperation { Kind: DocumentUpdateKind.Push } op => Builders<BsonDocument>.Update.Push(field, this.OperandToBson(op.Operand)),
                DocumentUpdateOperation { Kind: DocumentUpdateKind.Pull } op => Builders<BsonDocument>.Update.Pull(field, this.OperandToBson(op.Operand)),
                DocumentUpdateOperation { Kind: DocumentUpdateKind.AddToSet } op => Builders<BsonDocument>.Update.AddToSet(field, this.OperandToBson(op.Operand)),
                _ => Builders<BsonDocument>.Update.Set(field, this.OperandToBson(value))
            });
        }
        updates.Add(Builders<BsonDocument>.Update.Set(MongoFields.UpdatedAt, MetadataSupport.UtcNowMilliseconds().UtcDateTime));
        return Builders<BsonDocument>.Update.Combine(updates);
    }

    // The same assignments as one aggregation-pipeline update, used when an increment is present: a $set stage of
    // computed values followed by an $unset stage. Operands go in as $literal so a string that starts with '$'
    // stays a string.
    UpdateDefinition<BsonDocument> BuildPipelineUpdate(IReadOnlyList<(string JsonPath, object? Value)> assignments)
    {
        var set = new BsonDocument();
        var unset = new BsonArray();
        foreach (var (jsonPath, value) in assignments)
        {
            var field = $"{MongoFields.Data}.{jsonPath}";
            var current = new BsonString("$" + field);
            var currentArray = new BsonDocument("$ifNull", new BsonArray { current, new BsonArray() });
            switch (value)
            {
                case DocumentUpdateOperation { Kind: DocumentUpdateKind.Unset }:
                    unset.Add(field);
                    break;
                case DocumentUpdateOperation { Kind: DocumentUpdateKind.Increment } op:
                    set[field] = new BsonDocument("$add", new BsonArray
                    {
                        new BsonDocument("$ifNull", new BsonArray { current, 0 }),
                        this.OperandToBson(op.Operand)
                    });
                    break;
                case DocumentUpdateOperation { Kind: DocumentUpdateKind.Push } op:
                    set[field] = new BsonDocument("$concatArrays", new BsonArray { currentArray, new BsonArray { Literal(this.OperandToBson(op.Operand)) } });
                    break;
                case DocumentUpdateOperation { Kind: DocumentUpdateKind.Pull } op:
                    set[field] = new BsonDocument("$cond", new BsonArray
                    {
                        new BsonDocument("$eq", new BsonArray { current, BsonNull.Value }),
                        current,
                        new BsonDocument("$filter", new BsonDocument
                        {
                            { "input", current },
                            { "cond", new BsonDocument("$ne", new BsonArray { "$$this", Literal(this.OperandToBson(op.Operand)) }) }
                        })
                    });
                    break;
                case DocumentUpdateOperation { Kind: DocumentUpdateKind.AddToSet } op:
                {
                    var item = Literal(this.OperandToBson(op.Operand));
                    set[field] = new BsonDocument("$cond", new BsonArray
                    {
                        new BsonDocument("$in", new BsonArray { item, currentArray }),
                        currentArray,
                        new BsonDocument("$concatArrays", new BsonArray { currentArray, new BsonArray { item } })
                    });
                    break;
                }
                default:
                    set[field] = Literal(this.OperandToBson(value));
                    break;
            }
        }
        set[MongoFields.UpdatedAt] = new BsonDateTime(MetadataSupport.UtcNowMilliseconds().UtcDateTime);

        var stages = new List<BsonDocument> { new("$set", set) };
        if (unset.Count > 0)
            stages.Add(new BsonDocument("$unset", unset));
        return Builders<BsonDocument>.Update.Pipeline(PipelineDefinition<BsonDocument, BsonDocument>.Create(stages));
    }

    // Without pipeline updates, $inc / $push / $addToSet reject a field stored as JSON null. Turn those nulls into the
    // value the operation treats them as (0 or []) first, so the classic operators then behave like everywhere else.
    async Task NormalizeNullOperandsAsync(
        IMongoCollection<BsonDocument> collection,
        FilterDefinition<BsonDocument> filter,
        IReadOnlyList<(string JsonPath, object? Value)> assignments,
        CancellationToken ct)
    {
        var nullable = assignments
            .Select(a => (a.JsonPath, Replacement: NullReplacement(a.Value)))
            .Where(a => a.Replacement != null);

        foreach (var (jsonPath, replacement) in nullable)
        {
            var field = $"{MongoFields.Data}.{jsonPath}";
            var isNull = Builders<BsonDocument>.Filter.And(filter, Builders<BsonDocument>.Filter.Type(field, BsonType.Null));
            await collection.UpdateManyAsync(isNull, Builders<BsonDocument>.Update.Set(field, replacement), cancellationToken: ct).ConfigureAwait(false);
        }
    }

    static BsonValue? NullReplacement(object? value) => value switch
    {
        DocumentUpdateOperation { Kind: DocumentUpdateKind.Increment } => new BsonInt32(0),
        DocumentUpdateOperation { Kind: DocumentUpdateKind.Push or DocumentUpdateKind.AddToSet } => new BsonArray(),
        _ => null
    };

    static BsonDocument Literal(BsonValue value) => new("$literal", value);

    // A set value or operation operand as BSON, formatted the way a document write formats it.
    BsonValue OperandToBson(object? value)
        => value == null ? BsonNull.Value : ConvertJsonToBson(JsonUpdateApplier.ToJson(value, this.jsonOptions));

    // ── Compensating transaction wrapper ────────────────────────────────

    sealed class MongoDbCompensatingStore(MongoDbDocumentStore inner) : CompensatingStore
    {
        protected override IDocumentStore Inner => inner;

        public override async Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default)
        {
            await inner.Insert(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            var accessor = inner.IdCache.GetOrCreate(inner.FindTypeInfo(jsonTypeInfo));
            this.TrackInsert(inner.ResolveTypeNameFor<T>(), accessor.GetIdAsString(document));
        }

        protected override async Task DeleteTrackedAsync(string typeName, string id, CancellationToken ct)
        {
            var collection = inner.database.GetCollection<BsonDocument>(inner.options.ResolveCollectionName(typeName));
            var filter = Builders<BsonDocument>.Filter.Eq(MongoFields.Id, CompositeId(typeName, id));
            await collection.DeleteOneAsync(filter, ct).ConfigureAwait(false);
        }
    }

    // ── Private helpers ────────────────────────────────────────────────

    static int ReadVersion(BsonDocument data, string jsonPath)
    {
        var parts = jsonPath.Split('.');
        BsonValue current = data;
        foreach (var part in parts)
        {
            if (current is not BsonDocument obj || !obj.TryGetValue(part, out var next))
                return 0;
            current = next;
        }
        return current.IsInt32 ? current.AsInt32 : current.IsInt64 ? (int)current.AsInt64 : 0;
    }

    static BsonValue ConvertJsonToBson(string? json)
    {
        if (json == null) return BsonNull.Value;
        // Wrap so non-object values still parse: {"v": ...}
        var doc = BsonDocument.Parse($"{{\"v\":{json}}}");
        return doc["v"];
    }

    static string StripNullProperties(string json) => JsonMergePatch.StripNullsRecursive(json);

    // A merge patch has two things to drop before it reaches the row: nulls (an unset reference property) and
    // an unset embedding, which is a non-nullable ReadOnlyMemory<float> and so serializes as [] rather than
    // null. Without the second, the merge would overwrite the stored vector with an empty array while the
    // index write read the same emptiness as "not supplied". See JsonMergePatch.StripUnsetVector.
    string StripMergePatch<T>(string json) where T : class
        => JsonMergePatch.StripUnsetVector(
            JsonMergePatch.StripNullsRecursive(json),
            this.options.Mappings.ResolveVectorMapping(typeof(T))?.JsonPath);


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

}
