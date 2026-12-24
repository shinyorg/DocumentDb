using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using NRedisStack;
using NRedisStack.RedisStackCommands;
using NRedisStack.Search;
using NRedisStack.Search.Literals.Enums;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;
using StackExchange.Redis;

namespace Shiny.DocumentDb.Redis;

/// <summary>
/// Redis Stack implementation of <see cref="IDocumentStore"/> over RedisJSON + RediSearch. Each document is a
/// RedisJSON key <c>doc:{typeName}:{id}</c>; a per-type RediSearch index (built lazily from the declared
/// <c>MapIndexedProperty</c>/<c>MapFullTextProperty</c>/<c>MapVectorProperty</c> fields) drives server-side
/// full-text, vector, and <c>FT.AGGREGATE</c> grouping, while general LINQ predicates evaluate client-side
/// after a candidate load (index pushdown shrinks the candidate set). Requires the RedisJSON and RediSearch
/// modules — plain Redis is not supported.
/// </summary>
/// <remarks>
/// RedisJSON keeps a JSON number as a 64-bit integer or a 64-bit float, so a stored <see cref="decimal"/> with more
/// than ~15 significant digits, or a <see cref="ulong"/> above <see cref="long.MaxValue"/>, comes back rounded.
/// Store such values as strings (e.g. <c>[JsonNumberHandling(JsonNumberHandling.WriteAsString)]</c>) when exact
/// round-tripping matters.
/// </remarks>
public partial class RedisDocumentStore : DocumentProviderBase, IDocumentStore, IDocumentMaintenance, IObservableDocumentStore, IUnitOfWorkEngine, IDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    readonly RedisDocumentStoreOptions options;
    readonly IConnectionMultiplexer mux;
    readonly bool ownsMux;
    readonly IDatabase db;
    readonly JsonCommands json;
    readonly SearchCommands ft;
    readonly JsonSerializerOptions jsonOptions;
    readonly IdAccessorCache idCache;
    readonly string keyPrefix;
    Action<string>? logging;


    readonly SemaphoreSlim initGate = new(1, 1);
    bool modulesChecked;
    readonly ConcurrentDictionary<Type, IReadOnlyList<RedisIndexField>> indexFields = new();
    readonly ConcurrentDictionary<Type, byte> indexEnsured = new();

    /// <summary>Constructs the store and wires DI-registered interceptors from <paramref name="serviceProvider"/>.</summary>
    public RedisDocumentStore(RedisDocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        this.AttachServiceProvider(serviceProvider);
        this.logging = DocumentStoreLogging.Compose(this.logging, this.Logger);
    }

    public RedisDocumentStore(RedisDocumentStoreOptions options)
    {
        this.options = options;
        this.jsonOptions = options.JsonSerializerOptions ?? new JsonSerializerOptions(DocumentStoreDefaults.JsonSerializerOptions);
        this.logging = options.Logging;
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);
        this.keyPrefix = string.IsNullOrEmpty(options.KeyNamespace) ? "" : options.KeyNamespace + ":";

        if (options.Multiplexer != null)
        {
            this.mux = options.Multiplexer;
            this.ownsMux = false;
        }
        else
        {
            if (string.IsNullOrWhiteSpace(options.ConnectionString))
                throw new InvalidOperationException("Either Multiplexer or ConnectionString must be set on RedisDocumentStoreOptions.");
            this.mux = ConnectionMultiplexer.Connect(options.ConnectionString);
            this.ownsMux = true;
        }
        this.db = options.Database >= 0 ? this.mux.GetDatabase(options.Database) : this.mux.GetDatabase();
        this.json = this.db.JSON();
        this.ft = this.db.FT();

        options.ResolveVersionJsonPaths(this.jsonOptions);
        options.ResolveVectorJsonPaths(this.jsonOptions);
        options.Mappings.ResolveVectorIndexKinds(VectorIndexKind.Hnsw);
        options.ResolveFullTextJsonPaths(this.jsonOptions);
        options.ResolveSpatialJsonPaths(this.jsonOptions);
        options.ResolveComputedJsonNames(this.jsonOptions);
        DocumentConfigurationValidator.Validate(options);
    }

    protected override InterceptorPipeline Interceptors => this.options.Interceptors;
    protected override DocumentMappingRegistry Mappings => this.options.Mappings;
    protected override IdAccessorCache IdCache => this.idCache;
    protected override JsonTypeInfo<T>? ResolveTypeInfo<T>(JsonTypeInfo<T>? provided) where T : class => this.FindTypeInfo(provided);
    protected override string ResolveDocumentTypeName<T>() where T : class => this.ResolveTypeName<T>();
    internal RedisDocumentStoreOptions Options => this.options;
    internal JsonSerializerOptions JsonOptions => this.jsonOptions;

    public bool SupportsVector => this.options.Mappings.VectorMappings.Count > 0;
    public bool SupportsFullText => this.options.Mappings.FullTextMappings.Count > 0;
    public bool SupportsSpatial => this.options.Mappings.SpatialMappings.Count > 0;

    public void Dispose()
    {
        if (!this.DisposeSuppressed)
        {
            this.initGate.Dispose();
            if (this.ownsMux && this.mux is IDisposable d)
                d.Dispose();
        }
    }

    void Log(string message) => this.logging?.Invoke(message);

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);
    /// <summary>Everything the shared query base needs from this store, built once per root query. Computed
    /// properties are not wired in here — LoadDocumentsAsync already applies them on the way out.</summary>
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

    // ── Key builders (namespace-aware) ──────────────────────────────────
    string DocKey(string typeName, string id) => $"{this.keyPrefix}doc:{typeName}:{id}";
    string DocScanPattern(string typeName) => $"{EscapeGlob(this.keyPrefix)}doc:{EscapeGlob(typeName)}:*";
    string DocIndexPrefix(string typeName) => $"{this.keyPrefix}doc:{typeName}:";
    string SeqKey(string typeName) => $"{this.keyPrefix}seq:{typeName}";
    string IndexName(string typeName) => $"{this.keyPrefix}idx:{typeName}";

    // ── Module probe + index management ─────────────────────────────────

    async Task EnsureModulesAsync(CancellationToken ct)
    {
        if (this.modulesChecked)
            return;
        await this.initGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (this.modulesChecked)
                return;

            try
            {
                await this.ft._ListAsync().ConfigureAwait(false);
            }
            catch (RedisServerException ex)
            {
                throw new NotSupportedException(
                    "The RediSearch module is not loaded on this Redis server. Shiny.DocumentDb.Redis requires " +
                    "Redis Stack (RedisJSON + RediSearch), Redis 8+, or Redis Enterprise with the modules. " +
                    "Plain Redis is not supported.", ex);
            }

            try
            {
                await this.db.ExecuteAsync("JSON.TYPE", $"{this.keyPrefix}__docdb_probe__").ConfigureAwait(false);
            }
            catch (RedisServerException ex)
            {
                throw new NotSupportedException(
                    "The RedisJSON module is not loaded on this Redis server. Shiny.DocumentDb.Redis requires " +
                    "Redis Stack (RedisJSON + RediSearch), Redis 8+, or Redis Enterprise with the modules.", ex);
            }
            this.modulesChecked = true;
        }
        finally
        {
            this.initGate.Release();
        }
    }

    internal IReadOnlyList<RedisIndexField> IndexFieldsFor<T>()
        => this.indexFields.GetOrAdd(typeof(T), _ => this.BuildIndexFields<T>());

    IReadOnlyList<RedisIndexField> BuildIndexFields<T>()
    {
        var fields = new List<RedisIndexField>();

        foreach (var spec in this.options.ResolveIndexedSpecs(typeof(T)))
        {
            var jsonPath = string.Join('.', spec.ClrSegments.Select(s => this.jsonOptions.PropertyNamingPolicy?.ConvertName(s) ?? s));
            fields.Add(new RedisIndexField
            {
                ClrPath = string.Join('.', spec.ClrSegments),
                JsonPath = jsonPath,
                Kind = spec.IsNumeric ? RedisFieldKind.Numeric : RedisFieldKind.Tag
            });
        }

        var ft = this.options.ResolveFullTextMapping(typeof(T));
        if (ft != null)
        {
            foreach (var path in ft.JsonPaths)
                fields.Add(new RedisIndexField { ClrPath = path, JsonPath = path, Kind = RedisFieldKind.Text });
        }

        var vector = this.options.ResolveVectorMapping(typeof(T));
        if (vector != null)
            fields.Add(new RedisIndexField { ClrPath = vector.PropertyName, JsonPath = vector.JsonPath, Kind = RedisFieldKind.Vector });

        return fields;
    }

    /// <summary>Creates the per-type RediSearch index (lazy, cached). Returns true when an index exists for the type.</summary>
    async Task<bool> EnsureIndexAsync<T>(CancellationToken ct)
    {
        await this.EnsureModulesAsync(ct).ConfigureAwait(false);
        var fields = this.IndexFieldsFor<T>();
        if (fields.Count == 0)
            return false;

        if (this.indexEnsured.ContainsKey(typeof(T)))
            return true;

        var typeName = this.ResolveTypeName<T>();
        var indexName = this.IndexName(typeName);
        var schema = new Schema();
        foreach (var f in fields)
        {
            var name = new FieldName(f.SchemaPath, f.Alias);
            switch (f.Kind)
            {
                case RedisFieldKind.Numeric:
                    schema.AddNumericField(name, sortable: true);
                    break;
                case RedisFieldKind.Text:
                    schema.AddTextField(name, sortable: true);
                    break;
                case RedisFieldKind.Vector:
                    var vm = this.options.ResolveVectorMapping(typeof(T))!;
                    schema.AddHnswVectorField(name, Schema.VectorField.VectorType.FLOAT32, vm.Dimensions, MapMetric(vm.Metric));
                    break;
                default:
                    // Case-sensitive, and split on a control character rather than the default ',' — a TAG field
                    // holds one whole string value here, and an equality pushdown must find it verbatim.
                    schema.AddTagField(name, sortable: true, separator: TagSeparator, caseSensitive: true);
                    break;
            }
        }

        var createParams = new FTCreateParams()
            .On(IndexDataType.JSON)
            .Prefix(this.DocIndexPrefix(typeName));

        this.Log($"Redis FT.CREATE {indexName}");
        try
        {
            await this.ft.CreateAsync(indexName, createParams, schema).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (ex.Message.Contains("already exists", StringComparison.OrdinalIgnoreCase))
        {
            // Idempotent — the index survives across store instances sharing the same Redis. One created from a
            // different field set, or by an older version (case-folded, ','-separated TAG fields), would give wrong
            // pushdown answers, so it is dropped (documents kept) and rebuilt from the current mappings.
            if (!await this.IsIndexCurrentAsync(indexName, fields).ConfigureAwait(false))
            {
                this.Log($"Redis FT.DROPINDEX {indexName} (definition changed) + FT.CREATE");
                await this.ft.DropIndexAsync(indexName).ConfigureAwait(false);
                await this.ft.CreateAsync(indexName, createParams, schema).ConfigureAwait(false);
                await this.WaitForIndexingAsync(indexName, ct).ConfigureAwait(false);
            }
        }
        this.indexEnsured.TryAdd(typeof(T), 0);
        return true;
    }

    /// <summary>The TAG separator: a control character no ordinary string value contains, so a value is indexed
    /// as one tag instead of being split (the RediSearch default splits on ',').</summary>
    internal const string TagSeparator = "\u001f";

    // Compares an existing index's attributes (FT.INFO) with the fields the current mappings declare: the same
    // attribute names, and every TAG attribute case-sensitive with this provider's separator.
    async Task<bool> IsIndexCurrentAsync(string indexName, IReadOnlyList<RedisIndexField> fields)
    {
        var info = (RedisResult[])(await this.db.ExecuteAsync("FT.INFO", indexName).ConfigureAwait(false))!;
        var attributes = new List<string[]>();
        for (var i = 0; i + 1 < info.Length; i += 2)
        {
            if (info[i].ToString() == "attributes")
                attributes.AddRange(((RedisResult[])info[i + 1]!).Select(a => ((RedisResult[])a!).Select(t => t.ToString()).ToArray()));
        }

        var byName = attributes
            .Select(tokens => (Name: TokenAfter(tokens, "attribute"), Tokens: tokens))
            .Where(a => a.Name != null)
            .GroupBy(a => a.Name!, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.First().Tokens, StringComparer.Ordinal);
        if (byName.Count != fields.Count)
            return false;

        foreach (var field in fields)
        {
            if (!byName.TryGetValue(field.Alias, out var tokens))
                return false;
            var isTag = string.Equals(TokenAfter(tokens, "type"), "TAG", StringComparison.OrdinalIgnoreCase);
            if (isTag != (field.Kind == RedisFieldKind.Tag))
                return false;
            if (isTag && (!tokens.Contains("CASESENSITIVE", StringComparer.OrdinalIgnoreCase) || TokenAfter(tokens, "SEPARATOR") != TagSeparator))
                return false;
        }
        return true;
    }

    static string? TokenAfter(string[] tokens, string name)
    {
        var i = Array.FindIndex(tokens, t => string.Equals(t, name, StringComparison.OrdinalIgnoreCase));
        return i >= 0 && i + 1 < tokens.Length ? tokens[i + 1] : null;
    }

    // A rebuilt index back-fills in the background; queries against it before that finishes would see a partial
    // candidate set, so wait for the initial scan to complete.
    async Task WaitForIndexingAsync(string indexName, CancellationToken ct)
    {
        while (true)
        {
            var info = (RedisResult[])(await this.db.ExecuteAsync("FT.INFO", indexName).ConfigureAwait(false))!;
            var indexing = "0";
            for (var i = 0; i + 1 < info.Length; i += 2)
            {
                if (info[i].ToString() == "indexing")
                    indexing = info[i + 1].ToString();
            }
            if (indexing == "0")
                return;
            await Task.Delay(50, ct).ConfigureAwait(false);
        }
    }

    static Schema.VectorField.VectorDistanceMetric MapMetric(VectorDistance metric) => metric switch
    {
        VectorDistance.Cosine => Schema.VectorField.VectorDistanceMetric.CosineDistance,
        VectorDistance.Euclidean => Schema.VectorField.VectorDistanceMetric.EuclideanDistance,
        VectorDistance.DotProduct => Schema.VectorField.VectorDistanceMetric.InnerProduct,
        _ => throw new NotSupportedException($"Vector metric {metric} is not supported by the Redis provider.")
    };

    // ── JSON envelope IO (raw commands, deterministic) ──────────────────

    Task SetJsonAsync(string key, string envelopeJson)
        => this.db.ExecuteAsync("JSON.SET", key, "$", envelopeJson);

    /// <summary>Atomic insert: JSON.SET with NX only writes when the key does not already exist,
    /// so concurrent inserts of the same id race safely (one wins). Returns false if the key existed.</summary>
    async Task<bool> SetJsonIfNotExistsAsync(string key, string envelopeJson)
    {
        var result = await this.db.ExecuteAsync("JSON.SET", key, "$", envelopeJson, "NX").ConfigureAwait(false);
        return !result.IsNull;
    }

    async Task<JsonObject?> GetEnvelopeAsync(string key)
        => (await this.GetRawEnvelopeAsync(key).ConfigureAwait(false)).Envelope;

    // The envelope together with the exact JSON the server returned for it — the raw form is what the Match write
    // guard compares against, so a read-modify-write only lands if nothing changed the key in between.
    async Task<(string? Raw, JsonObject? Envelope)> GetRawEnvelopeAsync(string key)
    {
        var result = await this.db.ExecuteAsync("JSON.GET", key).ConfigureAwait(false);
        if (result.IsNull)
            return (null, null);
        var raw = (string?)result;
        return (raw, RedisDocument.ParseEnvelope(raw));
    }

    async Task<bool> DeleteKeyAsync(string key)
    {
        var result = await this.db.ExecuteAsync("JSON.DEL", key).ConfigureAwait(false);
        return (long)result > 0;
    }

    // ── Serialization ───────────────────────────────────────────────────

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
    internal static string Serialize<T>(T value, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => MetadataSupport.StripFromBody(
            Shiny.DocumentDb.Internal.DocumentShapes.Serialize(value, typeInfo, options),
            MetadataSupport.For(typeInfo, options));

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    internal static T? Deserialize<T>(string json, JsonTypeInfo<T>? typeInfo, JsonSerializerOptions options)
        => Shiny.DocumentDb.Internal.DocumentShapes.Deserialize(json, typeInfo, options);

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Reflection path only used when typeInfo is null.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Reflection path only used when typeInfo is null.")]
    static string ResolvePropertyPath<T>(Expression<Func<T, object>> property, JsonSerializerOptions options, JsonTypeInfo<T>? typeInfo)
        => typeInfo != null
            ? IndexExpressionHelper.ResolveJsonPath(property, options, typeInfo)
            : IndexExpressionHelper.ResolveJsonPath(property, options);

    DocumentMetadataAccessor? MetadataFor<T>(JsonTypeInfo<T>? typeInfo) => MetadataSupport.For(typeInfo, this.jsonOptions);

    /// <summary>
    /// Stamps a <see cref="DocumentMetadata"/> property on the instance the caller just wrote, with the exact
    /// <paramref name="now"/> the envelope was written with. <paramref name="inserted"/> is true only when this
    /// write created the key.
    /// </summary>
    void StampWritten<T>(T document, JsonTypeInfo<T>? typeInfo, DateTime now, bool inserted) where T : class
    {
        var stamp = new DateTimeOffset(now);
        this.MetadataFor(typeInfo)?.StampWrite(document, stamp, inserted ? stamp : null);
    }

    // The envelope's createdAt/updatedAt onto a DocumentMetadata property — the body never carries them.
    void StampFromEnvelope<T>(T document, JsonObject envelope, JsonTypeInfo<T>? typeInfo) where T : class
        => this.MetadataFor(typeInfo)?.Stamp(
            document,
            MetadataSupport.FromValue(RedisDocument.GetCreatedAt(envelope)) ?? default,
            MetadataSupport.FromValue(RedisDocument.GetUpdatedAt(envelope)) ?? default);

    // Materializes an envelope's body and stamps its metadata — every typed read of a stored key goes through here,
    // so predicates evaluated client-side (and callers) see the envelope timestamps.
    T? MaterializeEnvelope<T>(JsonObject? envelope, JsonTypeInfo<T>? typeInfo) where T : class
    {
        var dataJson = envelope == null ? null : RedisDocument.GetDataJson(envelope);
        var doc = dataJson == null ? null : this.Materialize(dataJson, typeInfo);
        if (doc != null)
            this.StampFromEnvelope(doc, envelope!, typeInfo);
        return doc;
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

    // ── Ids ─────────────────────────────────────────────────────────────

    // Int/Long ids auto-generate via a per-type INCR counter — a genuine differentiator (every other NoSQL
    // provider throws here). The value is monotonic per store, not globally meaningful.
    async Task<string> GenerateIdAsync<T>(IdAccessor<T> accessor, string typeName) where T : class
    {
        switch (accessor.Kind)
        {
            case IdKind.Guid:
                return Guid.NewGuid().ToString("N");
            case IdKind.String:
                return Guid.NewGuid().ToString();
            case IdKind.Int:
            case IdKind.Long:
                var next = await this.db.StringIncrementAsync(this.SeqKey(typeName)).ConfigureAwait(false);
                return next.ToString(CultureInfo.InvariantCulture);
            case IdKind.Custom:
                return accessor.GenerateOrThrow();
            default:
                throw new InvalidOperationException($"Unsupported Id kind: {accessor.Kind}");
        }
    }

    // Keep the per-type counter ahead of an explicitly-assigned numeric id so a later auto-gen never collides.
    async Task BumpSeqIfNeededAsync<T>(IdAccessor<T> accessor, string typeName, string id) where T : class
    {
        if (accessor.Kind is IdKind.Int or IdKind.Long && long.TryParse(id, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n))
        {
            var seqKey = this.SeqKey(typeName);
            var cur = (long?)await this.db.StringGetAsync(seqKey).ConfigureAwait(false) ?? 0;
            if (n > cur)
                await this.db.StringSetAsync(seqKey, n).ConfigureAwait(false);
        }
    }

    // ── IDocumentStore: query entry ─────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        return new RedisDocumentQuery<T>(this, typeInfo);
    }

    // ── Insert ──────────────────────────────────────────────────────────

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
        await this.EnsureIndexAsync<T>(cancellationToken).ConfigureAwait(false);

        var hadId = !accessor.IsDefaultId(document);
        var id = await this.ResolveInsertIdAsync(write, accessor => this.GenerateIdAsync(accessor, typeName));
        if (hadId)
            await this.BumpSeqIfNeededAsync(accessor, typeName, id).ConfigureAwait(false);

        versionMapping?.SetVersion(document, 1);
        var preparedBlobs = this.PrepareBlobs(document);
        var json = Serialize(document, typeInfo, this.jsonOptions);
        var key = this.DocKey(typeName, id);

        var now = DateTime.UtcNow;
        var envelope = RedisDocument.BuildEnvelope(id, typeName, json, now, versionMapping != null ? 1 : null);
        this.Log($"Redis JSON.SET {key} NX");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
        await this.PersistAsync(key, envelope, typeName, id, RedisWriteGuard.MustNotExist, null,
            [], this.UniqueEntries(typeName, json, () => document), cancellationToken).ConfigureAwait(false);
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
        var versionMapping = this.options.ResolveVersionMapping(typeof(T));
        await this.EnsureIndexAsync<T>(cancellationToken).ConfigureAwait(false);

        var srcList = documents as IReadOnlyList<T> ?? documents.ToList();

        DocumentWriteContext[]? ctxs = null;
        if (this.HasPerDocInterceptors)
        {
            var mutable = srcList.ToList();
            ctxs = await this.RunBeforeWriteBatchAsync(mutable, typeName, cancellationToken).ConfigureAwait(false);
            srcList = mutable;
        }

        var writes = new List<(string Key, string Envelope, string Id, T Doc, IReadOnlyList<UniqueIndexEntry> Entries)>(srcList.Count);
        var now = DateTime.UtcNow;
        foreach (var document in srcList)
        {
            string id;
            if (accessor.IsDefaultId(document))
            {
                if (accessor.Kind == IdKind.String)
                    throw new InvalidOperationException($"Insert requires a non-empty string Id on '{typeof(T).Name}'.");
                id = await this.GenerateIdAsync(accessor, typeName).ConfigureAwait(false);
                accessor.SetId(document, id);
            }
            else
            {
                id = accessor.GetIdAsString(document);
                await this.BumpSeqIfNeededAsync(accessor, typeName, id).ConfigureAwait(false);
            }

            versionMapping?.SetVersion(document, 1);
            var json = Serialize(document, typeInfo, this.jsonOptions);
            writes.Add((this.DocKey(typeName, id), RedisDocument.BuildEnvelope(id, typeName, json, now, versionMapping != null ? 1 : null), id, document,
                this.UniqueEntries(typeName, json, () => document)));
        }

        if (writes.Count == 0)
            return 0;

        // Guard duplicates before committing so a plain conflict fails before the first write: an id repeated inside
        // the batch, then an id already stored.
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var w in writes)
        {
            if (!seen.Add(w.Id))
                throw new InvalidOperationException($"A document of type '{typeName}' with Id '{w.Id}' already exists.");
        }
        foreach (var w in writes)
        {
            if (await this.db.KeyExistsAsync(w.Key).ConfigureAwait(false))
                throw new InvalidOperationException($"A document of type '{typeName}' with Id '{w.Id}' already exists.");
        }

        await this.EnsureClaimableAsync(typeName, writes.Select(w => (w.Id, w.Entries)).ToList()).ConfigureAwait(false);

        // Every write is still NX-guarded: an insert racing this batch for the same id fails the batch instead of
        // being overwritten, and the documents this batch already wrote are taken back out.
        this.Log($"Redis BATCH JSON.SET {writes.Count} into {typeName}");
        var written = new List<string>(writes.Count);
        try
        {
            foreach (var w in writes)
            {
                await this.PersistAsync(w.Key, w.Envelope, typeName, w.Id, RedisWriteGuard.MustNotExist, null, [], w.Entries, cancellationToken).ConfigureAwait(false);
                written.Add(w.Id);
            }
        }
        catch
        {
            foreach (var id in written)
                await this.DeleteDocumentAsync(typeName, id).ConfigureAwait(false);
            throw;
        }
        foreach (var w in writes)
            this.StampWritten(w.Doc, typeInfo, now, inserted: true);

        for (var i = 0; i < srcList.Count; i++)
        {
            if (ctxs != null)
                await this.RunAfterWriteAsync(ctxs[i], writes[i].Id, versionMapping?.GetVersion(srcList[i]) ?? 1, cancellationToken).ConfigureAwait(false);
        }
        foreach (var w in writes)
            this.PublishChange(DocumentChangeType.Inserted, w.Id, w.Doc);
        return writes.Count;
    }

    // ── Update ──────────────────────────────────────────────────────────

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
        await this.EnsureIndexAsync<T>(cancellationToken).ConfigureAwait(false);

        var id = this.RequireDocumentId(write);
        var key = this.DocKey(typeName, id);
        var existing = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
        if (existing == null || !this.StoredPassesFilters<T>(existing, typeInfo))
            throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");

        int? expectedVersion = null;
        if (versionMapping != null)
        {
            var ev = versionMapping.GetVersion(document);
            var storedVersion = RedisDocument.GetVersion(existing);
            if (storedVersion != ev)
                throw new ConcurrencyException(typeName, id, ev, storedVersion);
            versionMapping.SetVersion(document, ev + 1);
            expectedVersion = ev;
        }

        var preparedBlobs = this.PrepareBlobs(document);
        var json = Serialize(document, typeInfo, this.jsonOptions);
        var now = DateTime.UtcNow;
        var envelope = RedisDocument.BuildEnvelope(id, typeName, json, now,
            versionMapping != null ? expectedVersion + 1 : null, RedisDocument.GetCreatedAt(existing));

        this.Log($"Redis UPDATE {key}");
        await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
        var existingJson = RedisDocument.GetDataJson(existing) ?? "{}";
        await this.PersistAsync(key, envelope, typeName, id,
            expectedVersion == null ? RedisWriteGuard.None : RedisWriteGuard.Version, expectedVersion,
            this.UniqueEntries(typeName, existingJson, () => this.Materialize(existingJson, typeInfo)!),
            this.UniqueEntries(typeName, json, () => document),
            cancellationToken).ConfigureAwait(false);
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
        await this.EnsureIndexAsync<T>(cancellationToken).ConfigureAwait(false);

        if (accessor.IsDefaultId(patch))
            throw new InvalidOperationException(
                $"Upsert requires a non-default Id on the document. Set the Id property on '{typeof(T).Name}' before calling Upsert.");

        var id = accessor.GetIdAsString(patch);
        var preparedBlobs = this.PrepareBlobs(patch);
        await this.BumpSeqIfNeededAsync(accessor, typeName, id).ConfigureAwait(false);
        var key = this.DocKey(typeName, id);
        var existing = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
        var now = DateTime.UtcNow;

        if (existing == null)
        {
            versionMapping?.SetVersion(patch, 1);
            var patchJson = this.StripMergePatch<T>(Serialize(patch, typeInfo, this.jsonOptions));
            var envelope = RedisDocument.BuildEnvelope(id, typeName, patchJson, now, versionMapping != null ? 1 : null);
            this.Log($"Redis UPSERT (insert) {key}");
            await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            await this.PersistAsync(key, envelope, typeName, id, RedisWriteGuard.None, null,
                [], this.UniqueEntries(typeName, patchJson, () => patch), cancellationToken).ConfigureAwait(false);
            // The key was absent, so this write created it — unlike the relational upsert, the insert branch is known.
            this.StampWritten(patch, typeInfo, now, inserted: true);
        }
        else
        {
            int? guardVersion = null;
            if (versionMapping != null)
            {
                var expectedVersion = versionMapping.GetVersion(patch);
                var storedVersion = RedisDocument.GetVersion(existing);
                if (expectedVersion > 0 && storedVersion != expectedVersion)
                    throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);
                versionMapping.SetVersion(patch, storedVersion + 1);
                if (expectedVersion > 0)
                    guardVersion = expectedVersion;
            }

            var patchJson = this.StripMergePatch<T>(Serialize(patch, typeInfo, this.jsonOptions));
            var originalData = RedisDocument.GetDataJson(existing) ?? "{}";
            var merged = MergeJson(originalData, patchJson);
            var newVersion = versionMapping != null ? versionMapping.GetVersion(patch) : (int?)null;
            var envelope = RedisDocument.BuildEnvelope(id, typeName, merged, now, newVersion, RedisDocument.GetCreatedAt(existing));

            this.Log($"Redis UPSERT (merge) {key}");
            await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
            await this.PersistAsync(key, envelope, typeName, id,
                guardVersion == null ? RedisWriteGuard.None : RedisWriteGuard.Version, guardVersion,
                this.UniqueEntries(typeName, originalData, () => this.Materialize(originalData, typeInfo)!),
                this.UniqueEntries(typeName, merged, () => this.Materialize(merged, typeInfo)!),
                cancellationToken).ConfigureAwait(false);
            this.StampWritten(patch, typeInfo, now, inserted: false);
        }

        await this.CompleteWriteAsync(write, id, versionMapping?.GetVersion(patch), DocumentChangeType.Updated, patch, cancellationToken).ConfigureAwait(false);
    }

    // Atomic compare-and-swap on the envelope version field via a Lua script. The version is read with the
    // JSONPath form ($.version → "[N]") so it does not depend on RedisJSON's legacy-path interpretation.
    // Returns: -1 not found, 0 version conflict, 1 written.
    const string CasScript = @"
if redis.call('EXISTS', KEYS[1]) == 0 then return -1 end
local v = redis.call('JSON.GET', KEYS[1], '$.version')
if v ~= ARGV[1] then return 0 end
redis.call('JSON.SET', KEYS[1], '$', ARGV[2])
return 1";

    async Task WriteWithVersionGuardAsync(string key, string envelope, string typeName, string id, int? expectedVersion, CancellationToken ct)
    {
        if (expectedVersion == null)
        {
            await this.SetJsonAsync(key, envelope).ConfigureAwait(false);
            return;
        }

        var result = await this.db.ScriptEvaluateAsync(
            CasScript,
            new RedisKey[] { key },
            new RedisValue[] { $"[{expectedVersion.Value.ToString(CultureInfo.InvariantCulture)}]", envelope }).ConfigureAwait(false);

        var code = (long)result;
        if (code == -1)
            throw new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update.");
        if (code == 0)
            throw new ConcurrencyException(typeName, id, expectedVersion.Value);
    }

    // ── SetProperty / RemoveProperty ────────────────────────────────────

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
        await this.EnsureIndexAsync<T>(cancellationToken).ConfigureAwait(false);

        var key = this.DocKey(typeName, resolvedId);
        this.Log($"Redis SET PROPERTY {key} Path={jsonPath}");
        var updated = await this.MutateStoredAsync(key, typeName, resolvedId, this.PassesGlobalFilters,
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
        await this.EnsureIndexAsync<T>(cancellationToken).ConfigureAwait(false);

        var key = this.DocKey(typeName, resolvedId);
        this.Log($"Redis REMOVE PROPERTY {key} Path={jsonPath}");
        var updated = await this.MutateStoredAsync(key, typeName, resolvedId, this.PassesGlobalFilters,
            node => RemoveNestedProperty(node, jsonPath),
            typeInfo, cancellationToken).ConfigureAwait(false);
        if (updated)
            this.PublishChange<T>(DocumentChangeType.Updated, resolvedId, null);
        return updated;
    }

    const int MaxMutateAttempts = 16;

    /// <summary>
    /// Read-modify-write of one stored body. The write is guarded on the exact envelope that was read, so a
    /// concurrent write between the read and the write is never overwritten: the mutation is re-applied to the
    /// fresh envelope instead. Returns false when the document is absent or <paramref name="eligible"/> rejects it.
    /// </summary>
    async Task<bool> MutateStoredAsync<T>(string key, string typeName, string id, Func<T, bool> eligible, Action<JsonObject> mutate, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        for (var attempt = 1; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            var (raw, existing) = await this.GetRawEnvelopeAsync(key).ConfigureAwait(false);
            var current = this.MaterializeEnvelope(existing, typeInfo);
            if (current == null || !eligible(current))
                return false;

            var originalJson = RedisDocument.GetDataJson(existing!) ?? "{}";
            var node = JsonNode.Parse(originalJson)!.AsObject();
            mutate(node);
            var updatedJson = node.ToJsonString();
            var envelope = RedisDocument.BuildEnvelope(id, typeName, updatedJson, DateTime.UtcNow,
                existing![RedisDocument.Version] != null ? RedisDocument.GetVersion(existing) : null, RedisDocument.GetCreatedAt(existing));

            var written = await this.PersistAsync(key, envelope, typeName, id, RedisWriteGuard.Match, null,
                this.UniqueEntries(typeName, originalJson, () => current),
                this.UniqueEntries(typeName, updatedJson, () => this.Materialize(updatedJson, typeInfo)!),
                ct, raw).ConfigureAwait(false);
            if (written)
                return true;
            if (attempt >= MaxMutateAttempts)
                throw new ConcurrencyException(typeName, id, RedisDocument.GetVersion(existing));
            // A randomized pause so writers that collided don't collide again in lockstep.
            await Task.Delay(Random.Shared.Next(1, 10 * Math.Min(attempt, 8)), ct).ConfigureAwait(false);
        }
    }

    // ── Get / GetDiff ───────────────────────────────────────────────────

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureModulesAsync(cancellationToken).ConfigureAwait(false);

        var key = this.DocKey(typeName, resolvedId);
        this.Log($"Redis GET {key}");
        var existing = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
        var doc = this.MaterializeEnvelope(existing, typeInfo);
        if (doc != null && !this.PassesGlobalFilters(doc))
            return null;
        if (doc != null)
            ComputedReadBack.Apply(new[] { doc }, this.options.ResolveComputedMappings(typeof(T)));
        return doc;
    }

    public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get_diff", typeof(T).Name, () => this.GetDiffImpl(id, modified, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<JsonPatchDocument<T>?> GetDiffImpl<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureModulesAsync(cancellationToken).ConfigureAwait(false);

        var key = this.DocKey(typeName, resolvedId);
        var existing = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
        if (existing == null || !this.StoredPassesFilters<T>(existing, typeInfo))
            return null;

        var originalJson = RedisDocument.GetDataJson(existing) ?? "{}";
        var modifiedJson = Serialize(modified, typeInfo, this.jsonOptions);
        return JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
    }

    // ── String query surface (unsupported — use LINQ) ───────────────────

    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Redis does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload, or FullTextSearch/NearestVectors for native search.");

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Redis does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload, or FullTextSearch/NearestVectors for native search.");

    // ── Count ───────────────────────────────────────────────────────────

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    async Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        if (!string.IsNullOrWhiteSpace(whereClause))
            throw new NotSupportedException("Redis does not support SQL WHERE clauses. Use the LINQ-based Query<T>() overload instead.");

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;
        var keys = await this.ScanKeysAsync(typeName, cancellationToken).ConfigureAwait(false);

        if (!hasFilters)
            return keys.Count;

        var matched = 0;
        foreach (var key in keys)
        {
            var env = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
            var doc = this.MaterializeEnvelope(env, typeInfo);
            if (doc != null && this.PassesGlobalFilters(doc))
                matched++;
        }
        return matched;
    }

    // ── Remove / Clear ──────────────────────────────────────────────────

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureModulesAsync(cancellationToken).ConfigureAwait(false);

        var write = await this.BeginWriteAsync<T>(DocumentOperation.Delete, null, id, null, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return write.CancelResult;

        var key = this.DocKey(typeName, resolvedId);
        if (this.options.ResolveQueryFilters(typeof(T)).Count > 0)
        {
            var existing = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
            if (existing == null || !this.StoredPassesFilters<T>(existing, null))
                return false;
        }

        this.Log($"Redis DELETE {key}");
        var deleted = await this.DeleteDocumentAsync(typeName, resolvedId).ConfigureAwait(false);
        if (deleted)
        {
            await this.DeleteBlobsAsync<T>(resolvedId, typeName).ConfigureAwait(false);
            await this.CompleteWriteAsync<T>(write, resolvedId, null, DocumentChangeType.Removed, null, cancellationToken, contextId: id).ConfigureAwait(false);
        }
        return deleted;
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureModulesAsync(cancellationToken).ConfigureAwait(false);
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        this.Log($"Redis CLEAR {typeName}");
        var keys = await this.ScanKeysAsync(typeName, cancellationToken).ConfigureAwait(false);
        var deleted = 0;
        foreach (var key in keys)
        {
            var eligible = true;
            if (hasFilters)
            {
                var env = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
                var doc = this.MaterializeEnvelope(env, typeInfo);
                eligible = doc != null && this.PassesGlobalFilters(doc);
            }
            var id = this.IdFromDocKey(typeName, key);
            if (eligible && await this.DeleteDocumentAsync(typeName, id).ConfigureAwait(false))
            {
                await this.DeleteBlobsAsync<T>(id, typeName).ConfigureAwait(false);
                deleted++;
            }
        }

        await this.RunAfterBulkAsync(bulkCtx, deleted, cancellationToken).ConfigureAwait(false);
        if (deleted > 0)
            this.PublishChange<T>(DocumentChangeType.Cleared, "", null);
        return deleted;
    }

    /// <inheritdoc />
    public async Task ClearAll(CancellationToken cancellationToken = default)
    {
        await this.EnsureModulesAsync(cancellationToken).ConfigureAwait(false);
        this.Log("Redis CLEAR ALL");
        // Unique-index reservations and blob payloads go with the documents they belong to.
        var prefix = EscapeGlob(this.keyPrefix);
        foreach (var pattern in new[] { $"{prefix}doc:*", $"{prefix}uq:*", $"{prefix}blob:*", $"{prefix}blobset:*" })
        {
            var keys = await this.ScanPatternAsync(pattern, cancellationToken).ConfigureAwait(false);
            // One DEL per key: under Redis Cluster a multi-key DEL across hash slots is refused.
            foreach (var key in keys)
                await this.db.KeyDeleteAsync(key).ConfigureAwait(false);
        }
    }

    // ── Batch remove (native loop) ──────────────────────────────────────

    public Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_remove", typeof(T).Name, () => this.BatchRemoveImpl<T>(ids, cancellationToken), r => r);

    async Task<int> BatchRemoveImpl<T>(IEnumerable<object> ids, CancellationToken cancellationToken) where T : class
    {
        var accessor = this.idCache.GetOrCreate<T>(null);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureModulesAsync(cancellationToken).ConfigureAwait(false);

        var removed = 0;
        if (!this.IsBatchRemoveFastEligible<T>())
        {
            // Filters, interceptors and blob sidecars all live in the single-document Remove.
            foreach (var id in ids)
            {
                if (await this.Remove<T>(id, cancellationToken).ConfigureAwait(false))
                    removed++;
            }
            return removed;
        }

        foreach (var id in ids)
        {
            var resolved = accessor.ResolveId(id);
            if (await this.DeleteDocumentAsync(typeName, resolved).ConfigureAwait(false))
            {
                removed++;
                this.PublishChange<T>(DocumentChangeType.Removed, resolved, null);
            }
        }
        return removed;
    }

    // The bare delete loop is only equivalent to Remove for a plain type: no global query filters to honour, no
    // per-document interceptor to run (or a suppression scope silencing them), and no blob sidecar to cascade.
    bool IsBatchRemoveFastEligible<T>() where T : class
        => this.options.ResolveQueryFilters(typeof(T)).Count == 0
        && this.options.ResolveBlobMappings(typeof(T)).Count == 0
        && (!this.HasPerDocInterceptors || DocumentOperationScope.Suppressed);

    // ── Unit of work (compensating apply) ───────────────────────────────

    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.Tracker.Track("transaction", "(transaction)", () => this.RunUnitImpl(work, cancellationToken));

    async Task RunUnitImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        var tx = new RedisCompensatingStore(this);
        var buffer = new List<Action>();
        this.PendingChanges.Value = buffer;
        try
        {
            await work(tx, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await tx.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
        finally
        {
            this.PendingChanges.Value = null;
        }
        foreach (var emit in buffer)
            emit();
    }

    // ── Change notifications (in-process) ───────────────────────────────

    public IAsyncEnumerable<DocumentChange<T>> NotifyOnChange<T>(CancellationToken cancellationToken = default) where T : class
        => this.Broadcaster.Observe<T>(cancellationToken);

    // ── Full-text search (RediSearch TEXT + BM25) ───────────────────────

    public Task<IReadOnlyList<FullTextResult<T>>> FullTextSearch<T>(
        string searchText,
        int maxResults = 50,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("full_text_search", typeof(T).Name, () => this.FullTextSearchImpl(searchText, maxResults, filter, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<FullTextResult<T>>> FullTextSearchImpl<T>(string searchText, int maxResults, Expression<Func<T, bool>>? filter, CancellationToken ct) where T : class
    {
        _ = this.options.ResolveFullTextMapping(typeof(T))
            ?? throw new NotSupportedException($"No full-text property mapped for type '{typeof(T).Name}'. Call MapFullTextProperty<{typeof(T).Name}>() in options.");
        ArgumentException.ThrowIfNullOrEmpty(searchText);
        if (maxResults <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxResults));

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureIndexAsync<T>(ct).ConfigureAwait(false);

        // Terms are OR-combined (contract). Escape then join with the RediSearch union operator.
        var terms = searchText.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var queryString = terms.Length == 0 ? "*" : string.Join(" | ", terms.Select(RedisSearchQueryBuilder.EscapeText));
        var page = filter == null ? maxResults : maxResults * 4;
        var postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);
        var results = new List<FullTextResult<T>>();

        // The filter runs client-side, so a page can come back short of maxResults after filtering: keep paging
        // through the ranked hits until the result is full or the index has no more.
        var offset = 0;
        var exhausted = false;
        while (results.Count < maxResults && !exhausted)
        {
            ct.ThrowIfCancellationRequested();
            var q = new Query(queryString).SetWithScores().SetNoContent().Limit(offset, page).Dialect(2);
            var result = await this.ft.SearchAsync(this.IndexName(typeName), q).ConfigureAwait(false);
            foreach (var doc in result.Documents.TakeWhile(_ => results.Count < maxResults))
            {
                var env = await this.GetEnvelopeAsync(doc.Id).ConfigureAwait(false);
                var model = this.MaterializeEnvelope(env, typeInfo);
                if (model != null && (postFilter == null || postFilter(model)))
                    results.Add(new FullTextResult<T> { Document = model, Score = doc.Score });
            }
            offset += page;
            exhausted = result.Documents.Count < page || offset >= result.TotalResults;
        }
        return results;
    }

    // ── Vector KNN (RediSearch HNSW/FLAT) ───────────────────────────────

    public Task<IReadOnlyList<VectorResult<T>>> NearestVectors<T>(
        ReadOnlyMemory<float> query,
        int k,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("nearest_vectors", typeof(T).Name, () => this.NearestVectorsImpl(query, k, filter, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<VectorResult<T>>> NearestVectorsImpl<T>(ReadOnlyMemory<float> query, int k, Expression<Func<T, bool>>? filter, CancellationToken ct) where T : class
    {
        var mapping = this.options.ResolveVectorMapping(typeof(T))
            ?? throw new NotSupportedException($"No vector property mapped for type '{typeof(T).Name}'. Call MapVectorProperty<{typeof(T).Name}>() in options.");
        if (query.Length != mapping.Dimensions)
            throw new ArgumentException($"Query vector has {query.Length} dimensions; mapping expects {mapping.Dimensions}.", nameof(query));
        if (k <= 0)
            throw new ArgumentOutOfRangeException(nameof(k));

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        await this.EnsureIndexAsync<T>(ct).ConfigureAwait(false);

        var field = this.IndexFieldsFor<T>().First(f => f.Kind == RedisFieldKind.Vector);
        var blob = MemoryMarshalToBytes(query.Span);
        var fetch = filter == null ? k : k * 4;
        var postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);
        var results = new List<VectorResult<T>>();

        // The filter runs client-side, so the nearest `fetch` hits can filter down to fewer than k. KNN has no
        // offset, so widen the neighbourhood (doubling) and evaluate only the hits past the ones already seen,
        // until k results are found or the index returns fewer hits than asked for (exhausted).
        var seen = 0;
        var exhausted = false;
        while (results.Count < k && !exhausted)
        {
            ct.ThrowIfCancellationRequested();
            var q = new Query($"*=>[KNN {fetch} @{field.Alias} $vec AS __vscore]")
                .AddParam("vec", blob)
                .SetSortBy("__vscore")
                .ReturnFields("__vscore")
                .Limit(0, fetch)
                .Dialect(2);

            var result = await this.ft.SearchAsync(this.IndexName(typeName), q).ConfigureAwait(false);
            foreach (var doc in result.Documents.Skip(seen).TakeWhile(_ => results.Count < k))
            {
                var env = await this.GetEnvelopeAsync(doc.Id).ConfigureAwait(false);
                var model = this.MaterializeEnvelope(env, typeInfo);
                if (model != null && (postFilter == null || postFilter(model)))
                {
                    var score = doc.GetProperties().FirstOrDefault(p => p.Key == "__vscore").Value;
                    results.Add(new VectorResult<T> { Document = model, Score = score.IsNull ? float.NaN : (float)(double)score });
                }
            }
            seen = result.Documents.Count;
            exhausted = result.Documents.Count < fetch;
            fetch *= 2;
        }
        return results;
    }

    static byte[] MemoryMarshalToBytes(ReadOnlySpan<float> span)
    {
        var bytes = new byte[span.Length * sizeof(float)];
        System.Runtime.InteropServices.MemoryMarshal.AsBytes(span).CopyTo(bytes);
        return bytes;
    }

    // ── Spatial (client-side haversine over mapped GeoPoint) ────────────

    public Task<IReadOnlyList<SpatialResult<T>>> WithinRadius<T>(GeoPoint center, double radiusMeters, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("within_radius", typeof(T).Name, () => this.SpatialImpl(center, filter, r => r.Where(x => x.Distance <= radiusMeters), null, cancellationToken), r => r.Count);

    public Task<IReadOnlyList<SpatialResult<T>>> NearestNeighbors<T>(GeoPoint center, int count, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("nearest_neighbors", typeof(T).Name, () => this.SpatialImpl(center, filter, r => r, count, cancellationToken), r => r.Count);

    public Task<IReadOnlyList<T>> WithinBoundingBox<T>(GeoBoundingBox box, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("within_box", typeof(T).Name, () => this.WithinBoundingBoxImpl(box, filter, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<SpatialResult<T>>> SpatialImpl<T>(GeoPoint center, Expression<Func<T, bool>>? filter, Func<IEnumerable<(T Doc, double Distance)>, IEnumerable<(T Doc, double Distance)>> shape, int? take, CancellationToken ct) where T : class
    {
        var mapping = this.options.ResolveSpatialMapping(typeof(T))
            ?? throw new NotSupportedException($"No spatial property mapped for type '{typeof(T).Name}'. Call MapSpatialProperty<{typeof(T).Name}>() in options.");
        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);

        var docs = await this.LoadDocumentsAsync(await this.ScanKeysAsync(typeName, ct).ConfigureAwait(false), typeInfo, ct).ConfigureAwait(false);
        var scored = new List<(T Doc, double Distance)>();
        foreach (var doc in docs)
        {
            var match = this.PassesGlobalFilters(doc) && (postFilter == null || postFilter(doc));
            var point = match ? mapping.GetGeoPoint(doc) : null;
            if (point is not null)
                scored.Add((doc, Haversine(center, point.Value)));
        }
        IEnumerable<(T Doc, double Distance)> ordered = scored.OrderBy(x => x.Distance);
        ordered = shape(ordered);
        if (take.HasValue)
            ordered = ordered.Take(take.Value);
        return ordered.Select(x => new SpatialResult<T> { Document = x.Doc, DistanceMeters = x.Distance }).ToList();
    }

    async Task<IReadOnlyList<T>> WithinBoundingBoxImpl<T>(GeoBoundingBox box, Expression<Func<T, bool>>? filter, CancellationToken ct) where T : class
    {
        var mapping = this.options.ResolveSpatialMapping(typeof(T))
            ?? throw new NotSupportedException($"No spatial property mapped for type '{typeof(T).Name}'. Call MapSpatialProperty<{typeof(T).Name}>() in options.");
        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);

        var docs = await this.LoadDocumentsAsync(await this.ScanKeysAsync(typeName, ct).ConfigureAwait(false), typeInfo, ct).ConfigureAwait(false);
        var results = new List<T>();
        foreach (var doc in docs)
        {
            var match = this.PassesGlobalFilters(doc) && (postFilter == null || postFilter(doc));
            var point = match ? mapping.GetGeoPoint(doc) : null;
            if (point is { } p
                && p.Latitude >= box.MinLatitude && p.Latitude <= box.MaxLatitude
                && p.Longitude >= box.MinLongitude && p.Longitude <= box.MaxLongitude)
                results.Add(doc);
        }
        return results;
    }

    static double Haversine(GeoPoint a, GeoPoint b)
    {
        const double r = 6_371_000d;
        var dLat = (b.Latitude - a.Latitude) * Math.PI / 180;
        var dLon = (b.Longitude - a.Longitude) * Math.PI / 180;
        var lat1 = a.Latitude * Math.PI / 180;
        var lat2 = b.Latitude * Math.PI / 180;
        var h = Math.Sin(dLat / 2) * Math.Sin(dLat / 2) + Math.Sin(dLon / 2) * Math.Sin(dLon / 2) * Math.Cos(lat1) * Math.Cos(lat2);
        return 2 * r * Math.Asin(Math.Min(1, Math.Sqrt(h)));
    }

    // ── Server-side GroupBy via FT.AGGREGATE (the differentiator) ───────

    /// <summary>
    /// Runs a genuine server-side <c>FT.AGGREGATE … GROUPBY … REDUCE COUNT/SUM</c> over the type's RediSearch
    /// index and returns one row per group. The group field (and any summed field) must be declared with
    /// <see cref="RedisDocumentStoreOptions.MapIndexedProperty"/>. This is where Redis differs from the other
    /// document providers, which group client-side.
    /// </summary>
    internal async Task<IReadOnlyList<(string Key, long Count, double Sum)>> ServerSideGroupByAsync<T>(
        Expression<Func<T, object>> groupField,
        Expression<Func<T, object>>? sumField,
        CancellationToken ct) where T : class
    {
        var hasIndex = await this.EnsureIndexAsync<T>(ct).ConfigureAwait(false);
        var fields = this.IndexFieldsFor<T>();
        var groupPath = string.Join('.', RedisSearchQueryBuilder.MemberPath(groupField));
        var groupFieldSpec = fields.FirstOrDefault(f => f.ClrPath == groupPath)
            ?? throw new NotSupportedException(
                $"Server-side GroupBy requires the group field '{groupPath}' to be declared with MapIndexedProperty<{typeof(T).Name}>().");
        if (!hasIndex)
            throw new NotSupportedException($"No RediSearch index exists for '{typeof(T).Name}'.");

        var reducers = new List<NRedisStack.Search.Aggregation.Reducer> { NRedisStack.Search.Aggregation.Reducers.Count().As("count") };
        if (sumField != null)
        {
            var sumPath = string.Join('.', RedisSearchQueryBuilder.MemberPath(sumField));
            var sumSpec = fields.FirstOrDefault(f => f.ClrPath == sumPath)
                ?? throw new NotSupportedException($"Server-side GroupBy sum requires '{sumPath}' to be declared with MapIndexedProperty<{typeof(T).Name}>().");
            reducers.Add(NRedisStack.Search.Aggregation.Reducers.Sum($"@{sumSpec.Alias}").As("sum"));
        }

        var request = new NRedisStack.Search.AggregationRequest("*", 2)
            .GroupBy($"@{groupFieldSpec.Alias}", reducers.ToArray());

        this.Log($"Redis FT.AGGREGATE {this.IndexName(this.ResolveTypeName<T>())} GROUPBY {groupFieldSpec.Alias}");
        var result = await this.ft.AggregateAsync(this.IndexName(this.ResolveTypeName<T>()), request).ConfigureAwait(false);

        var rows = new List<(string, long, double)>();
        var rowCount = (int)result.TotalResults;
        for (var i = 0; i < rowCount; i++)
        {
            var row = result.GetRow(i);
            if (row.FieldCount() > 0)
            {
                var key = (row.ContainsKey(groupFieldSpec.Alias) ? row.GetString(groupFieldSpec.Alias) : "") ?? "";
                var count = row.ContainsKey("count") ? row.GetLong("count") : 0;
                var sum = row.ContainsKey("sum") ? row.GetDouble("sum") : 0d;
                rows.Add((key, count, sum));
            }
        }
        return rows;
    }

    // ── Query-support helpers (used by RedisDocumentQuery) ──────────────

    IServer GetServer()
    {
        var endpoints = this.mux.GetEndPoints();
        return this.mux.GetServer(endpoints[0]);
    }

    // Every primary the multiplexer knows: under Redis Cluster each one owns a share of the keyspace, so a scan of
    // just the first endpoint would miss most keys. Replicas are skipped — they mirror a primary.
    IEnumerable<IServer> PrimaryServers()
        => this.mux.GetEndPoints()
            .Select(ep => this.mux.GetServer(ep))
            .Where(server => server.IsConnected && !server.IsReplica);

    /// <summary>SCANs <paramref name="pattern"/> across every primary. The pattern is a Redis glob: escape any
    /// literal part of it with <see cref="EscapeGlob"/>.</summary>
    internal async Task<List<string>> ScanPatternAsync(string pattern, CancellationToken ct)
    {
        var keys = new List<string>();
        foreach (var server in this.PrimaryServers())
        {
            await foreach (var key in server.KeysAsync(database: this.db.Database, pattern: pattern).WithCancellation(ct).ConfigureAwait(false))
                keys.Add(key!);
        }
        return keys;
    }

    /// <summary>Escapes the Redis glob metacharacters (<c>* ? [ ] \</c>) in a literal key fragment, so a type name
    /// or namespace containing them matches only itself in a SCAN pattern.</summary>
    internal static string EscapeGlob(string literal)
    {
        var sb = new System.Text.StringBuilder(literal.Length + 4);
        foreach (var c in literal)
        {
            if (c is '*' or '?' or '[' or ']' or '\\')
                sb.Append('\\');
            sb.Append(c);
        }
        return sb.ToString();
    }

    Task<List<string>> ScanKeysAsync(string typeName, CancellationToken ct)
        => this.ScanPatternAsync(this.DocScanPattern(typeName), ct);

    // Resolves candidate keys: an FT.SEARCH pushdown over indexed conjuncts when possible, else a full scan.
    // The caller re-applies the full predicate client-side, so the candidate set need only be a superset.
    internal async Task<List<string>> ResolveCandidateKeysAsync<T>(IReadOnlyList<Expression<Func<T, bool>>> predicates, CancellationToken ct) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var hasIndex = await this.EnsureIndexAsync<T>(ct).ConfigureAwait(false);
        if (!hasIndex)
            return await this.ScanKeysAsync(typeName, ct).ConfigureAwait(false);

        var query = RedisSearchQueryBuilder.BuildPushdown(predicates, this.IndexFieldsFor<T>());
        if (query == null)
            return await this.ScanKeysAsync(typeName, ct).ConfigureAwait(false);

        return await this.SearchKeysAsync(typeName, query, ct).ConfigureAwait(false);
    }

    async Task<List<string>> SearchKeysAsync(string typeName, string queryString, CancellationToken ct)
    {
        var indexName = this.IndexName(typeName);
        var keys = new List<string>();
        const int batch = 500;
        var offset = 0;
        this.Log($"Redis FT.SEARCH {indexName} '{queryString}'");
        while (!ct.IsCancellationRequested)
        {
            var q = new Query(queryString).SetNoContent().Limit(offset, batch).Dialect(2);
            var result = await this.ft.SearchAsync(indexName, q).ConfigureAwait(false);
            foreach (var doc in result.Documents)
                keys.Add(doc.Id);
            offset += batch;
            if (offset >= result.TotalResults || result.Documents.Count == 0)
                break;
        }
        return keys;
    }

    // Loads and deserializes the documents behind a candidate key list, honouring computed read-back.
    internal async Task<List<T>> LoadDocumentsAsync<T>(IReadOnlyList<string> keys, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        var results = new List<T>(keys.Count);
        foreach (var key in keys)
        {
            ct.ThrowIfCancellationRequested();
            var env = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
            var doc = this.MaterializeEnvelope(env, typeInfo);
            if (doc != null)
                results.Add(doc);
        }
        ComputedReadBack.Apply(results, this.options.ResolveComputedMappings(typeof(T)));
        return results;
    }

    internal async Task<int> DeleteWhereAsync<T>(IReadOnlyList<Expression<Func<T, bool>>> predicates, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var compiled = predicates.Select(ExpressionInterpreter.Interpret).ToList();
        var keys = await this.ResolveCandidateKeysAsync(predicates, ct).ConfigureAwait(false);
        var deleted = 0;
        foreach (var key in keys)
        {
            var env = await this.GetEnvelopeAsync(key).ConfigureAwait(false);
            var doc = this.MaterializeEnvelope(env, typeInfo);
            var id = this.IdFromDocKey(typeName, key);
            if (doc != null && compiled.All(p => p(doc)) && await this.DeleteDocumentAsync(typeName, id).ConfigureAwait(false))
            {
                await this.DeleteBlobsAsync<T>(id, typeName).ConfigureAwait(false);
                deleted++;
            }
        }
        return deleted;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Value serialization uses reflection when type is unknown.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Value serialization uses reflection when type is unknown.")]
    internal async Task<int> UpdatePropertyWhereAsync<T>(IReadOnlyList<Expression<Func<T, bool>>> predicates, string jsonPath, object? value, JsonTypeInfo<T>? typeInfo, CancellationToken ct) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var compiled = predicates.Select(ExpressionInterpreter.Interpret).ToList();
        var keys = await this.ResolveCandidateKeysAsync(predicates, ct).ConfigureAwait(false);
        var updated = 0;
        foreach (var key in keys)
        {
            // The predicate is re-checked against each fresh read, so a document that stopped matching between the
            // candidate scan and the write is left alone.
            if (await this.MutateStoredAsync(key, typeName, this.IdFromDocKey(typeName, key), (T doc) => compiled.All(p => p(doc)),
                    node => Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(node, jsonPath, value, this.jsonOptions),
                    typeInfo, ct).ConfigureAwait(false))
                updated++;
        }
        return updated;
    }

    bool StoredPassesFilters<T>(JsonObject envelope, JsonTypeInfo<T>? typeInfo) where T : class
    {
        if (this.options.ResolveQueryFilters(typeof(T)).Count == 0)
            return true;
        var doc = this.MaterializeEnvelope(envelope, typeInfo);
        return doc != null && this.PassesGlobalFilters(doc);
    }

    // ── Private helpers ─────────────────────────────────────────────────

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

    sealed class RedisCompensatingStore(RedisDocumentStore inner) : CompensatingStore
    {
        protected override IDocumentStore Inner => inner;

        public override async Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default)
        {
            await inner.Insert(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            var accessor = inner.IdCache.GetOrCreate(inner.FindTypeInfo(jsonTypeInfo));
            this.TrackInsert(inner.ResolveTypeNameFor<T>(), accessor.GetIdAsString(document));
        }

        protected override async Task DeleteTrackedAsync(string typeName, string id, CancellationToken ct)
            => await inner.DeleteDocumentAsync(typeName, id).ConfigureAwait(false);
    }
}
