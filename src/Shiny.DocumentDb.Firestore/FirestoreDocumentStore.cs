using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Google.Api.Gax;
using Google.Cloud.Firestore;
using Grpc.Core;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;

namespace Shiny.DocumentDb.Firestore;

/// <summary>
/// Google Firestore implementation of <see cref="IDocumentStore"/>. Each document type maps to its own
/// Firestore collection and the document body is stored as a native Firestore map, so fields auto-index and
/// <c>Where</c>/<c>OrderBy</c> push down. Optimistic concurrency uses a Firestore transaction guarded on the
/// mapped version field; change notifications ride native snapshot listeners.
/// </summary>
/// <remarks>
/// Numbers are stored as Firestore's native numeric types, which is what lets them index, range-compare and order: a
/// whole number that fits in 64 bits is an integer, and any other number is a 64-bit double. A <see cref="decimal"/>
/// (or an integer beyond <see cref="long"/>) therefore keeps only about 15–17 significant digits. Store such values as
/// strings (for example with a JSON converter) when every digit matters.
/// </remarks>
public partial class FirestoreDocumentStore : DocumentProviderBase, IDocumentStore, IDocumentMaintenance, IObservableDocumentStore, IChangeFeedDocumentStore, IUnitOfWorkEngine, IDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    const int BatchWriteChunkSize = 400; // Firestore caps a WriteBatch at 500 operations; stay under.

    readonly FirestoreDocumentStoreOptions options;
    readonly FirestoreDb db;
    readonly JsonSerializerOptions jsonOptions;
    readonly IdAccessorCache idCache;
    Action<string>? logging;

    /// <summary>Constructs the store and wires DI-registered interceptors from <paramref name="serviceProvider"/>.</summary>
    public FirestoreDocumentStore(FirestoreDocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        this.AttachServiceProvider(serviceProvider);
        this.logging = DocumentStoreLogging.Compose(this.logging, this.Logger);
    }

    public FirestoreDocumentStore(FirestoreDocumentStoreOptions options)
    {
        this.options = options;
        this.jsonOptions = options.JsonSerializerOptions ?? new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
        this.logging = options.Logging;
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);

        this.db = options.FirestoreDb ?? BuildDb(options);
        options.ResolveVersionJsonPaths(this.jsonOptions);
        DocumentConfigurationValidator.Validate(options);
    }

    static FirestoreDb BuildDb(FirestoreDocumentStoreOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.ProjectId))
            throw new InvalidOperationException(
                "FirestoreDocumentStoreOptions requires either a pre-built FirestoreDb or a ProjectId.");

        return new FirestoreDbBuilder
        {
            ProjectId = options.ProjectId,
            DatabaseId = options.DatabaseId,
            EmulatorDetection = options.EmulatorDetection
        }.Build();
    }

    void Log(string message) => this.logging?.Invoke(message);

    protected override InterceptorPipeline Interceptors => this.options.Interceptors;
    protected override DocumentMappingRegistry Mappings => this.options.Mappings;
    protected override IdAccessorCache IdCache => this.idCache;
    protected override JsonTypeInfo<T>? ResolveTypeInfo<T>(JsonTypeInfo<T>? provided) where T : class => this.FindTypeInfo(provided);
    protected override string ResolveDocumentTypeName<T>() where T : class => this.ResolveTypeName<T>();
    internal InterceptorPipeline InterceptorPipeline => this.options.Interceptors;
    internal FirestoreDocumentStoreOptions Options => this.options;
    internal JsonSerializerOptions JsonOptions => this.jsonOptions;
    internal FirestoreDb Database => this.db;

    /// <summary>
    /// No store-owned unmanaged resources to release — <see cref="FirestoreDb"/> owns and pools its
    /// own gRPC channels. Implemented so callers can deterministically dispose the store like the
    /// other providers; per-query change-feed listeners are disposed via their own subscription handles.
    /// </summary>
    public void Dispose() => GC.SuppressFinalize(this);

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);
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
    string ResolveCollectionName<T>() => this.options.ResolveCollectionName(typeof(T), this.ResolveTypeName<T>());
    internal string ResolveCollectionNameFor<T>() => this.ResolveCollectionName<T>();

    internal CollectionReference GetCollection<T>() => this.db.Collection(this.ResolveCollectionName<T>());

    // ── Serialization ────────────────────────────────────────────────────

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
    static string Serialize<T>(T value, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => MetadataSupport.StripFromBody(
            Shiny.DocumentDb.Internal.DocumentShapes.Serialize(value, typeInfo, options),
            MetadataSupport.For(typeInfo, options));

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static T? Deserialize<T>(string json, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => Shiny.DocumentDb.Internal.DocumentShapes.Deserialize(json, typeInfo, options);

    // The single materialize seam: every read (Get, queries, cursor pages, listeners) comes through here, so this is
    // where a DocumentMetadata property is stamped from the _meta envelope.
    internal T? DeserializeSnapshot<T>(DocumentSnapshot snapshot, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var map = snapshot.ToDictionary();
        var doc = Deserialize<T>(FirestoreDocument.MapToJson(map), typeInfo, this.jsonOptions);
        if (doc != null)
        {
            if (MetadataSupport.For(typeInfo, this.jsonOptions) is { } metadata)
            {
                var (createdAt, updatedAt) = FirestoreDocument.ReadTimestamps(map);
                metadata.Stamp(doc, createdAt ?? default, updatedAt ?? default);
            }
            this.AttachBlobLoaders(doc);
        }
        return doc;
    }

    /// <summary>
    /// Stamps a <see cref="DocumentMetadata"/> property on the instance a caller just wrote, with the exact envelope
    /// timestamp stored. <paramref name="inserted"/> is true only when the write is known to have created the document.
    /// </summary>
    void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTime writtenAt, bool inserted) where T : class
    {
        var at = new DateTimeOffset(writtenAt.ToUniversalTime());
        MetadataSupport.For(typeInfo, this.jsonOptions)?.StampWrite(document, at, inserted ? at : null);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static string ResolvePropertyPath<T>(Expression<Func<T, object>> property, JsonSerializerOptions options, JsonTypeInfo<T>? typeInfo)
        => typeInfo != null
            ? IndexExpressionHelper.ResolveJsonPath(property, options, typeInfo)
            : IndexExpressionHelper.ResolveJsonPath(property, options);

    string GenerateId<T>(IdAccessor<T> accessor) where T : class
        => accessor.Kind switch
        {
            IdKind.Guid => Guid.NewGuid().ToString("N"),
            IdKind.String => Guid.NewGuid().ToString(),
            IdKind.Custom => accessor.GenerateOrThrow(),
            IdKind.Int or IdKind.Long => throw new NotSupportedException(
                $"Firestore cannot auto-generate Int/Long Ids for '{typeof(T).Name}' (no cheap monotonic counter). " +
                "Use a Guid or string Id, or assign the Int/Long Id explicitly before Insert."),
            _ => throw new InvalidOperationException($"Unsupported Id kind: {accessor.Kind}")
        };

    // ── Global query filters ─────────────────────────────────────────────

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

    bool StoredPassesFilters<T>(DocumentSnapshot snapshot, JsonTypeInfo<T>? typeInfo) where T : class
    {
        if (this.options.ResolveQueryFilters(typeof(T)).Count == 0)
            return true;
        var doc = this.DeserializeSnapshot(snapshot, typeInfo);
        return doc != null && this.PassesGlobalFilters(doc);
    }

    static int ReadVersion(DocumentSnapshot snapshot, string jsonPath)
    {
        var map = snapshot.ToDictionary();
        var json = FirestoreDocument.MapToJson(map);
        var node = JsonNode.Parse(json);
        foreach (var part in jsonPath.Split('.'))
        {
            if (node is not JsonObject obj || !obj.TryGetPropertyValue(part, out node))
                return 0;
        }
        return node is JsonValue v && v.TryGetValue(out int i) ? i : 0;
    }

    // ── IDocumentStore ──────────────────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        return new FirestoreDocumentQuery<T>(this, typeInfo);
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

        var id = this.ResolveInsertId(write, accessor => this.GenerateId(accessor));

        versionMapping?.SetVersion(document, 1);
        var now = DateTime.UtcNow;
        var preparedBlobs = this.PrepareBlobs(document);
        var json = Serialize(document, typeInfo, this.jsonOptions);

        this.Log($"Firestore CREATE {this.ResolveCollectionName<T>()}/{id}");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
        if (this.UniqueIndexes<T>().Count > 0)
        {
            await this.WriteWithUniqueIndexesAsync<T>([id], typeName, typeInfo, now, snap => snap.Exists
                ? throw new InvalidOperationException($"A document of type '{typeName}' with Id '{id}' already exists.")
                : UniqueWrite.Put(json), cancellationToken).ConfigureAwait(false);
        }
        else
        {
            try
            {
                var reference = this.GetCollection<T>().Document(id);
                await RetryWhenAbortedAsync(
                    () => reference.CreateAsync(FirestoreDocument.BuildMap(json, typeName, now, now), cancellationToken),
                    cancellationToken).ConfigureAwait(false);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
            {
                throw new InvalidOperationException($"A document of type '{typeName}' with Id '{id}' already exists.", ex);
            }
        }
        this.StampWritten(document, typeInfo, now, inserted: true);
        await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(document) ?? 1, cancellationToken).ConfigureAwait(false);
    }

    // Firestore answers a write that lost a contention race with ABORTED — a retryable status, not a verdict. Concurrent
    // creates of one id are the common case: retrying lets the precondition decide, so exactly one create succeeds and
    // every other attempt surfaces ALREADY_EXISTS instead of a lock timeout.
    static async Task RetryWhenAbortedAsync(Func<Task> write, CancellationToken ct)
    {
        const int maxAttempts = 8;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await write().ConfigureAwait(false);
                return;
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.Aborted && attempt < maxAttempts)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(25 * attempt), ct).ConfigureAwait(false);
            }
        }
    }

    public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_insert", typeof(T).Name, () => this.BatchInsertImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchInsertImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var versionMapping = this.options.ResolveVersionMapping(typeof(T));

        var srcList = documents as IReadOnlyList<T> ?? documents.ToList();

        DocumentWriteContext[]? ctxs = null;
        if (this.HasPerDocInterceptors)
        {
            var mutable = srcList.ToList();
            ctxs = await this.RunBeforeWriteBatchAsync(mutable, typeName, cancellationToken).ConfigureAwait(false);
            srcList = mutable;
        }

        var collection = this.GetCollection<T>();
        var now = DateTime.UtcNow;
        var pending = new List<(string Id, Dictionary<string, object?> Map)>(srcList.Count);
        foreach (var document in srcList)
        {
            string id;
            if (accessor.IsDefaultId(document))
            {
                if (accessor.Kind == IdKind.String)
                    throw new InvalidOperationException($"Insert requires a non-empty string Id on '{typeof(T).Name}'.");
                id = this.GenerateId(accessor);
                accessor.SetId(document, id);
            }
            else
            {
                id = accessor.GetIdAsString(document);
            }

            versionMapping?.SetVersion(document, 1);
            pending.Add((id, FirestoreDocument.BuildMap(Serialize(document, typeInfo, this.jsonOptions), typeName, now, now)));
        }

        if (pending.Count == 0)
            return 0;

        this.Log($"Firestore BATCH CREATE {pending.Count} into {this.ResolveCollectionName<T>()}");
        if (this.UniqueIndexes<T>().Count > 0)
        {
            if (pending.Select(p => p.Id).Distinct(StringComparer.Ordinal).Count() != pending.Count)
                throw new InvalidOperationException($"A document of type '{typeName}' has a duplicate Id in the batch.");

            this.EnsureBatchKeysDistinct(pending, typeName, typeInfo);
            var bodies = pending.ToDictionary(p => p.Id, p => FirestoreDocument.MapToJson(AsStoredMap(p.Map)), StringComparer.Ordinal);
            await this.WriteWithUniqueIndexesAsync<T>(pending.Select(p => p.Id).ToList(), typeName, typeInfo, now, snap => snap.Exists
                ? throw new InvalidOperationException($"A document of type '{typeName}' with Id '{snap.Id}' already exists.")
                : UniqueWrite.Put(bodies[snap.Id]), cancellationToken).ConfigureAwait(false);
        }
        else
        {
            foreach (var chunk in pending.Chunk(BatchWriteChunkSize))
            {
                var batch = this.db.StartBatch();
                foreach (var (id, map) in chunk)
                    batch.Create(collection.Document(id), map);
                try
                {
                    await batch.CommitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
                {
                    throw new InvalidOperationException($"A document of type '{typeName}' has a duplicate Id in the batch.", ex);
                }
            }
        }

        foreach (var document in srcList)
            this.StampWritten(document, typeInfo, now, inserted: true);
        for (var i = 0; i < srcList.Count; i++)
        {
            if (ctxs != null)
                await this.RunAfterWriteAsync(ctxs[i], accessor.GetIdAsString(srcList[i]), versionMapping?.GetVersion(srcList[i]) ?? 1, cancellationToken).ConfigureAwait(false);
        }
        return pending.Count;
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
        var docRef = this.GetCollection<T>().Document(id);
        var now = DateTime.UtcNow;
        this.Log($"Firestore UPDATE {this.ResolveCollectionName<T>()}/{id}");
        await this.SyncBlobsAsync<T>(id, typeName, this.PrepareBlobs(document), prune: true, cancellationToken).ConfigureAwait(false);

        if (this.UniqueIndexes<T>().Count > 0)
        {
            var expectedVersion = versionMapping?.GetVersion(document);
            await this.WriteWithUniqueIndexesAsync<T>([id], typeName, typeInfo, now, snap =>
            {
                if (!snap.Exists || !this.StoredPassesFilters(snap, typeInfo))
                    throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");

                if (versionMapping != null)
                {
                    var storedVersion = ReadVersion(snap, versionMapping.JsonPath);
                    if (storedVersion != expectedVersion)
                        throw new ConcurrencyException(typeName, id, expectedVersion!.Value, storedVersion);
                    versionMapping.SetVersion(document, expectedVersion!.Value + 1);
                }
                return UniqueWrite.Put(Serialize(document, typeInfo, this.jsonOptions));
            }, cancellationToken).ConfigureAwait(false);
        }
        else if (versionMapping != null)
        {
            var expectedVersion = versionMapping.GetVersion(document);
            await this.db.RunTransactionAsync(async tx =>
            {
                var snap = await tx.GetSnapshotAsync(docRef, cancellationToken).ConfigureAwait(false);
                if (!snap.Exists || !this.StoredPassesFilters(snap, typeInfo))
                    throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");

                var storedVersion = ReadVersion(snap, versionMapping.JsonPath);
                if (storedVersion != expectedVersion)
                    throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);

                versionMapping.SetVersion(document, expectedVersion + 1);
                var createdAt = FirestoreDocument.ReadTimestamps(snap.ToDictionary()).CreatedAt?.UtcDateTime ?? now;
                var map = FirestoreDocument.BuildMap(Serialize(document, typeInfo, this.jsonOptions), typeName, createdAt, now);
                tx.Set(docRef, map, SetOptions.Overwrite);
            }, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var snap = await docRef.GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
            if (!snap.Exists || !this.StoredPassesFilters(snap, typeInfo))
                throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");

            var createdAt = FirestoreDocument.ReadTimestamps(snap.ToDictionary()).CreatedAt?.UtcDateTime ?? now;
            var map = FirestoreDocument.BuildMap(Serialize(document, typeInfo, this.jsonOptions), typeName, createdAt, now);
            await docRef.SetAsync(map, SetOptions.Overwrite, cancellationToken).ConfigureAwait(false);
        }

        this.StampWritten(document, typeInfo, now, inserted: false);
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
        var docRef = this.GetCollection<T>().Document(id);
        var now = DateTime.UtcNow;
        if (this.UniqueIndexes<T>().Count > 0)
        {
            var expectedVersion = versionMapping?.GetVersion(patch) ?? 0;
            var created = false;
            await this.SyncBlobsAsync<T>(id, typeName, this.PrepareBlobs(patch), prune: false, cancellationToken).ConfigureAwait(false);
            this.Log($"Firestore UPSERT {this.ResolveCollectionName<T>()}/{id}");
            await this.WriteWithUniqueIndexesAsync<T>([id], typeName, typeInfo, now, stored =>
            {
                // Decided per attempt — a retried transaction may see the document another writer just created.
                created = !stored.Exists;
                if (created)
                {
                    versionMapping?.SetVersion(patch, 1);
                    return UniqueWrite.Put(StripNullProperties(Serialize(patch, typeInfo, this.jsonOptions)));
                }

                if (versionMapping != null)
                {
                    var storedVersion = ReadVersion(stored, versionMapping.JsonPath);
                    if (expectedVersion > 0 && storedVersion != expectedVersion)
                        throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);
                    versionMapping.SetVersion(patch, storedVersion + 1);
                }
                var patchJson = StripNullProperties(Serialize(patch, typeInfo, this.jsonOptions));
                return UniqueWrite.Put(MergeJson(FirestoreDocument.MapToJson(stored.ToDictionary()), patchJson));
            }, cancellationToken).ConfigureAwait(false);
            this.StampWritten(patch, typeInfo, now, created);
            await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(patch), cancellationToken).ConfigureAwait(false);
            return;
        }

        await this.SyncBlobsAsync<T>(id, typeName, this.PrepareBlobs(patch), prune: false, cancellationToken).ConfigureAwait(false);

        // Read and write in one transaction, so a concurrent writer between the read and the write retries this upsert
        // instead of being overwritten; the insert branch uses Create, which can never replace a document.
        var expected = versionMapping?.GetVersion(patch) ?? 0;
        var inserted = false;
        await this.db.RunTransactionAsync(async tx =>
        {
            var snap = await tx.GetSnapshotAsync(docRef, cancellationToken).ConfigureAwait(false);
            inserted = !snap.Exists;
            if (inserted)
            {
                versionMapping?.SetVersion(patch, 1);
                var patchJson = StripNullProperties(Serialize(patch, typeInfo, this.jsonOptions));
                this.Log($"Firestore UPSERT (insert) {this.ResolveCollectionName<T>()}/{id}");
                tx.Create(docRef, FirestoreDocument.BuildMap(patchJson, typeName, now, now));
            }
            else
            {
                if (versionMapping != null)
                {
                    var storedVersion = ReadVersion(snap, versionMapping.JsonPath);
                    if (expected > 0 && storedVersion != expected)
                        throw new ConcurrencyException(typeName, id, expected, storedVersion);
                    versionMapping.SetVersion(patch, storedVersion + 1);
                }

                var patchJson = StripNullProperties(Serialize(patch, typeInfo, this.jsonOptions));
                var createdAt = FirestoreDocument.ReadTimestamps(snap.ToDictionary()).CreatedAt?.UtcDateTime ?? now;
                var merged = MergeJson(FirestoreDocument.MapToJson(snap.ToDictionary()), patchJson);
                this.Log($"Firestore UPSERT (merge) {this.ResolveCollectionName<T>()}/{id}");
                tx.Set(docRef, FirestoreDocument.BuildMap(merged, typeName, createdAt, now), SetOptions.Overwrite);
            }
        }, ContendedTransaction, cancellationToken).ConfigureAwait(false);

        this.StampWritten(patch, typeInfo, now, inserted);
        await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(patch), cancellationToken).ConfigureAwait(false);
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
        var docRef = this.GetCollection<T>().Document(resolvedId);

        if (this.UniqueIndexes<T>().Count > 0)
        {
            this.Log($"Firestore SET PROPERTY {this.ResolveCollectionName<T>()}/{resolvedId} Path={jsonPath}");
            var written = await this.WriteWithUniqueIndexesAsync<T>([resolvedId], typeName, typeInfo, stored =>
            {
                if (!stored.Exists || !this.StoredPassesFilters(stored, typeInfo))
                    return UniqueWrite.Skip;
                var body = JsonNode.Parse(FirestoreDocument.MapToJson(stored.ToDictionary()))!.AsObject();
                Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(body, jsonPath, value, this.jsonOptions);
                return UniqueWrite.Put(body.ToJsonString());
            }, cancellationToken).ConfigureAwait(false);
            return written > 0;
        }

        this.Log($"Firestore SET PROPERTY {this.ResolveCollectionName<T>()}/{resolvedId} Path={jsonPath}");
        return await this.MutateStoredAsync(
            docRef,
            typeName,
            snap => this.StoredPassesFilters(snap, typeInfo),
            body => Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(body, jsonPath, value, this.jsonOptions),
            cancellationToken).ConfigureAwait(false);
    }

    // Transactions that several writers may race on one document: Firestore aborts all but one and the SDK re-runs the
    // rest, so allow more re-runs than the SDK default of five before giving up.
    static readonly TransactionOptions ContendedTransaction = TransactionOptions.ForMaxAttempts(16);

    // Read-modify-write of one stored body inside a Firestore transaction: a concurrent write to the document between
    // the read and the write aborts and retries this one against the new body, so no update is lost. Returns false
    // when the document is missing or not eligible.
    async Task<bool> MutateStoredAsync(
        DocumentReference docRef,
        string typeName,
        Func<DocumentSnapshot, bool> eligible,
        Action<JsonObject> mutate,
        CancellationToken cancellationToken)
    {
        var written = false;
        await this.db.RunTransactionAsync(async tx =>
        {
            var snap = await tx.GetSnapshotAsync(docRef, cancellationToken).ConfigureAwait(false);
            written = snap.Exists && eligible(snap);
            if (written)
            {
                var stored = snap.ToDictionary();
                var body = JsonNode.Parse(FirestoreDocument.MapToJson(stored))!.AsObject();
                mutate(body);
                var now = DateTime.UtcNow;
                var createdAt = FirestoreDocument.ReadTimestamps(stored).CreatedAt?.UtcDateTime ?? now;
                tx.Set(docRef, FirestoreDocument.BuildMap(body.ToJsonString(), typeName, createdAt, now), SetOptions.Overwrite);
            }
        }, ContendedTransaction, cancellationToken).ConfigureAwait(false);
        return written;
    }

    public Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove_property", typeof(T).Name, () => this.RemovePropertyImpl(id, property, jsonTypeInfo, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemovePropertyImpl<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var jsonPath = ResolvePropertyPath(property, this.jsonOptions, typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var docRef = this.GetCollection<T>().Document(resolvedId);

        if (this.UniqueIndexes<T>().Count > 0)
        {
            this.Log($"Firestore REMOVE PROPERTY {this.ResolveCollectionName<T>()}/{resolvedId} Path={jsonPath}");
            var written = await this.WriteWithUniqueIndexesAsync<T>([resolvedId], typeName, typeInfo, stored =>
            {
                if (!stored.Exists || !this.StoredPassesFilters(stored, typeInfo))
                    return UniqueWrite.Skip;
                var body = JsonNode.Parse(FirestoreDocument.MapToJson(stored.ToDictionary()))!.AsObject();
                RemoveNestedProperty(body, jsonPath);
                return UniqueWrite.Put(body.ToJsonString());
            }, cancellationToken).ConfigureAwait(false);
            return written > 0;
        }

        this.Log($"Firestore REMOVE PROPERTY {this.ResolveCollectionName<T>()}/{resolvedId} Path={jsonPath}");
        return await this.MutateStoredAsync(
            docRef,
            typeName,
            snap => this.StoredPassesFilters(snap, typeInfo),
            body => RemoveNestedProperty(body, jsonPath),
            cancellationToken).ConfigureAwait(false);
    }

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var docRef = this.GetCollection<T>().Document(resolvedId);

        this.Log($"Firestore GET {this.ResolveCollectionName<T>()}/{resolvedId}");
        var snap = await docRef.GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
        if (!snap.Exists)
            return null;

        var doc = this.DeserializeSnapshot(snap, typeInfo);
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
        var docRef = this.GetCollection<T>().Document(resolvedId);

        var snap = await docRef.GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
        if (!snap.Exists || !this.StoredPassesFilters(snap, typeInfo))
            return null;

        var originalJson = FirestoreDocument.MapToJson(snap.ToDictionary());
        var modifiedJson = Serialize(modified, typeInfo, this.jsonOptions);
        return JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
    }

    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Firestore has no server-side query language. Use the LINQ-based Query<T>() overload instead.");

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Firestore has no server-side query language. Use the LINQ-based Query<T>() overload instead.");

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    async Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        if (!string.IsNullOrWhiteSpace(whereClause))
            throw new NotSupportedException("Firestore has no server-side query language. Use the LINQ-based Query<T>() overload instead.");

        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;
        this.Log($"Firestore COUNT {this.ResolveCollectionName<T>()}");

        if (!hasFilters)
        {
            var snapshot = await this.GetCollection<T>().Count().GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
            return (int)(snapshot.Count ?? 0);
        }

        var typeInfo = this.FindTypeInfo<T>(null);
        var matched = 0;
        await foreach (var doc in this.LoadDocumentsAsync(typeInfo, null, cancellationToken).ConfigureAwait(false))
            if (this.PassesGlobalFilters(doc))
                matched++;
        return matched;
    }

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var docRef = this.GetCollection<T>().Document(resolvedId);

        var write = await this.BeginWriteAsync<T>(DocumentOperation.Delete, null, id, null, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return write.CancelResult;

        if (this.UniqueIndexes<T>().Count > 0)
        {
            this.Log($"Firestore DELETE {this.ResolveCollectionName<T>()}/{resolvedId}");
            var removed = await this.WriteWithUniqueIndexesAsync<T>([resolvedId], typeName, null, stored =>
                stored.Exists && this.StoredPassesFilters<T>(stored, null) ? UniqueWrite.Remove : UniqueWrite.Skip,
                cancellationToken).ConfigureAwait(false);
            if (removed == 0)
                return false;
        }
        else
        {
            var snap = await docRef.GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
            if (!snap.Exists || !this.StoredPassesFilters<T>(snap, null))
                return false;

            this.Log($"Firestore DELETE {this.ResolveCollectionName<T>()}/{resolvedId}");
            await docRef.DeleteAsync(Precondition.None, cancellationToken).ConfigureAwait(false);
        }
        await this.DeleteBlobsAsync<T>(resolvedId, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, null, cancellationToken).ConfigureAwait(false);
        return true;
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var collection = this.GetCollection<T>();
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        this.Log($"Firestore CLEAR {this.ResolveCollectionName<T>()}");
        var snapshot = await ((Query)collection).GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
        var toDelete = snapshot.Documents
            .Where(doc => !hasFilters || (this.DeserializeSnapshot(doc, typeInfo) is { } model && this.PassesGlobalFilters(model)))
            .Select(doc => doc.Reference)
            .ToList();

        var deleted = await this.DeleteDocumentsAsync(toDelete, typeName, typeInfo, cancellationToken).ConfigureAwait(false);
        await this.DeleteBlobsAsync<T>(toDelete, cancellationToken).ConfigureAwait(false);
        await this.RunAfterBulkAsync(bulkCtx, deleted, cancellationToken).ConfigureAwait(false);
        return deleted;
    }

    // Deletes documents of T, releasing their unique-index reservations in the same transaction when T has any.
    Task<int> DeleteDocumentsAsync<T>(IReadOnlyList<DocumentReference> refs, string typeName, JsonTypeInfo<T>? typeInfo, CancellationToken cancellationToken) where T : class
        => this.UniqueIndexes<T>().Count == 0
            ? this.DeleteRefsAsync(refs, cancellationToken)
            : this.WriteWithUniqueIndexesAsync<T>(refs.Select(r => r.Id).ToList(), typeName, typeInfo,
                stored => stored.Exists ? UniqueWrite.Remove : UniqueWrite.Skip, cancellationToken);

    async Task<int> DeleteRefsAsync(IReadOnlyList<DocumentReference> refs, CancellationToken cancellationToken)
    {
        var deleted = 0;
        foreach (var chunk in refs.Chunk(BatchWriteChunkSize))
        {
            var batch = this.db.StartBatch();
            foreach (var reference in chunk)
                batch.Delete(reference);
            await batch.CommitAsync(cancellationToken).ConfigureAwait(false);
            deleted += chunk.Length;
        }
        return deleted;
    }

    /// <inheritdoc />
    public async Task ClearAll(CancellationToken cancellationToken = default)
    {
        this.Log("Firestore CLEAR ALL");
        // With a CollectionPrefix the store owns only its "{prefix}_" collections (documents, unique reservations and
        // blobs alike); other stores sharing the database keep theirs.
        var prefix = string.IsNullOrWhiteSpace(this.options.CollectionPrefix) ? null : this.options.CollectionPrefix + "_";
        var collections = this.db.ListRootCollectionsAsync()
            .Where(c => prefix == null || c.Id.StartsWith(prefix, StringComparison.Ordinal));
        await foreach (var collection in collections.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            var snapshot = await ((Query)collection).GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
            var refs = snapshot.Documents.Select(d => d.Reference).ToList();
            await this.DeleteRefsAsync(refs, cancellationToken).ConfigureAwait(false);
        }
    }

    // ── Unit of work (compensating, matching the MongoDB/Cosmos single-node model) ─────

    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.Tracker.Track("transaction", "(transaction)", () => this.RunUnitAsyncImpl(work, cancellationToken));

    async Task RunUnitAsyncImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        // Firestore transactions require all reads before any writes, which the mixed insert/update/remove
        // replay of a unit cannot satisfy. We use the compensating pattern (as MongoDB/Cosmos do): inserts are
        // tracked and deleted on failure; update/upsert/remove are applied against the live store.
        var tx = new FirestoreCompensatingStore(this);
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

    // ── Internal helpers used by FirestoreDocumentQuery ─────────────────

    internal async IAsyncEnumerable<T> LoadDocumentsAsync<T>(
        JsonTypeInfo<T>? typeInfo,
        IReadOnlyList<FirestoreClause>? pushdown,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default) where T : class
    {
        var snapshot = await this.RunQueryAsync<T>(pushdown, cancellationToken).ConfigureAwait(false);
        foreach (var doc in snapshot.Documents)
        {
            var model = this.DeserializeSnapshot(doc, typeInfo);
            if (model != null)
                yield return model;
        }
    }

    // Applies the pushable clauses server-side; if the resulting query needs a composite index that isn't
    // provisioned (FAILED_PRECONDITION), retries as a full collection scan so results are still correct.
    async Task<QuerySnapshot> RunQueryAsync<T>(IReadOnlyList<FirestoreClause>? pushdown, CancellationToken cancellationToken) where T : class
    {
        Query query = this.GetCollection<T>();
        if (pushdown is { Count: > 0 })
        {
            foreach (var clause in pushdown)
                query = Apply(query, clause);
        }

        try
        {
            return await query.GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode is StatusCode.FailedPrecondition or StatusCode.InvalidArgument && pushdown is { Count: > 0 })
        {
            this.Log($"Firestore pushdown fell back to full scan ({ex.StatusCode}): {ex.Status.Detail}");
            return await ((Query)this.GetCollection<T>()).GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    static Query Apply(Query query, FirestoreClause clause) => clause.Op switch
    {
        FirestoreOp.Equal => query.WhereEqualTo(clause.Path, clause.Value),
        FirestoreOp.GreaterThan => query.WhereGreaterThan(clause.Path, clause.Value),
        FirestoreOp.GreaterThanOrEqual => query.WhereGreaterThanOrEqualTo(clause.Path, clause.Value),
        FirestoreOp.LessThan => query.WhereLessThan(clause.Path, clause.Value),
        FirestoreOp.LessThanOrEqual => query.WhereLessThanOrEqualTo(clause.Path, clause.Value),
        _ => query
    };

    internal IReadOnlyList<FirestoreClause> BuildPushdown<T>(IEnumerable<Expression<Func<T, bool>>> predicates, JsonTypeInfo<T>? typeInfo) where T : class
        => FirestoreExpressionVisitor.Extract(predicates, this.jsonOptions, typeInfo);

    internal async Task<int> DeleteWhereAsync<T>(Func<T, bool> predicate, IReadOnlyList<FirestoreClause>? pushdown, JsonTypeInfo<T>? typeInfo, CancellationToken cancellationToken) where T : class
    {
        var snapshot = await this.RunQueryAsync<T>(pushdown, cancellationToken).ConfigureAwait(false);
        var toDelete = new List<DocumentReference>();
        foreach (var doc in snapshot.Documents)
        {
            var model = this.DeserializeSnapshot(doc, typeInfo);
            if (model != null && predicate(model))
                toDelete.Add(doc.Reference);
        }
        var deleted = await this.DeleteDocumentsAsync(toDelete, this.ResolveTypeName<T>(), typeInfo, cancellationToken).ConfigureAwait(false);
        await this.DeleteBlobsAsync<T>(toDelete, cancellationToken).ConfigureAwait(false);
        return deleted;
    }

    async Task DeleteBlobsAsync<T>(IReadOnlyList<DocumentReference> refs, CancellationToken cancellationToken) where T : class
    {
        if (this.BlobMappings<T>().Count == 0)
            return;
        foreach (var reference in refs)
            await this.DeleteBlobsAsync<T>(reference.Id, cancellationToken).ConfigureAwait(false);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    internal async Task<int> UpdatePropertyWhereAsync<T>(Func<T, bool> predicate, string jsonPath, object? value, IReadOnlyList<FirestoreClause>? pushdown, JsonTypeInfo<T>? typeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var snapshot = await this.RunQueryAsync<T>(pushdown, cancellationToken).ConfigureAwait(false);
        var matched = new List<DocumentSnapshot>();
        foreach (var doc in snapshot.Documents)
        {
            var model = this.DeserializeSnapshot(doc, typeInfo);
            if (model != null && predicate(model))
                matched.Add(doc);
        }

        if (this.UniqueIndexes<T>().Count > 0)
        {
            return await this.WriteWithUniqueIndexesAsync<T>(matched.Select(d => d.Id).ToList(), typeName, typeInfo, stored =>
            {
                if (!stored.Exists)
                    return UniqueWrite.Skip;
                var body = JsonNode.Parse(FirestoreDocument.MapToJson(stored.ToDictionary()))!.AsObject();
                Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(body, jsonPath, value, this.jsonOptions);
                return UniqueWrite.Put(body.ToJsonString());
            }, cancellationToken).ConfigureAwait(false);
        }

        // Each match is rewritten in its own transaction, re-checking the predicate against the body it reads — a
        // document changed since the scan is updated from its current state, or skipped if it no longer matches.
        var updated = 0;
        foreach (var doc in matched)
        {
            var written = await this.MutateStoredAsync(
                doc.Reference,
                typeName,
                snap => this.DeserializeSnapshot(snap, typeInfo) is { } model && predicate(model),
                body => Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(body, jsonPath, value, this.jsonOptions),
                cancellationToken).ConfigureAwait(false);
            if (written)
                updated++;
        }
        return updated;
    }

    // ── Private helpers ─────────────────────────────────────────────────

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

    sealed class FirestoreCompensatingStore(FirestoreDocumentStore inner) : CompensatingStore
    {
        protected override IDocumentStore Inner => inner;

        public override async Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default)
        {
            await inner.Insert(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            var accessor = inner.idCache.GetOrCreate(inner.FindTypeInfo(jsonTypeInfo));
            this.TrackInsert(inner.ResolveCollectionNameFor<T>(), accessor.GetIdAsString(document));
        }

        protected override Task DeleteTrackedAsync(string collectionName, string id, CancellationToken ct)
            => inner.DeleteTrackedDocumentAsync(collectionName, id, ct);
    }
}
