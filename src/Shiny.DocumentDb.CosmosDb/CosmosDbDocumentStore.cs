using Shiny.DocumentDb.Internal.Query;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq.Expressions;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Azure.Cosmos;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb.CosmosDb;

public partial class CosmosDbDocumentStore : DocumentProviderBase, IDocumentStore, ITemporalDocumentStore, IChangeFeedDocumentStore, IDocumentMaintenance, IUnitOfWorkEngine, IAsyncDisposable, IDisposable
{
    /// <inheritdoc />
    public JsonSerializerOptions JsonSerializerOptions => this.jsonOptions;

    /// <inheritdoc />
    public async Task ClearAll(CancellationToken cancellationToken = default)
    {
        await this.initSemaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (this.database == null)
            {
                var dbResponse = await this.client
                    .CreateDatabaseIfNotExistsAsync(this.options.DatabaseName, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                this.database = dbResponse.Database;
            }

            var names = new List<string>();
            using (var iterator = this.database.GetContainerQueryIterator<ContainerProperties>())
            {
                while (iterator.HasMoreResults)
                {
                    var page = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
                    foreach (var props in page)
                        names.Add(props.Id);
                }
            }

            // Dropping the containers wipes their data; EnsureContainerAsync recreates them lazily on
            // next access with the correct partition key / indexing policy.
            foreach (var name in names)
                await this.database.GetContainer(name)
                    .DeleteContainerAsync(cancellationToken: cancellationToken)
                    .ConfigureAwait(false);

            this.initializedContainers.Clear();
        }
        finally
        {
            this.initSemaphore.Release();
        }
    }

    readonly CosmosDbDocumentStoreOptions options;
    readonly CosmosClient client;
    readonly bool ownsClient;
    readonly JsonSerializerOptions jsonOptions;
    readonly IdAccessorCache idCache;
    Action<string>? logging;
    readonly SemaphoreSlim initSemaphore = new(1, 1);
    // ConcurrentDictionary (not HashSet): the fast-path ContainsKey in EnsureContainerAsync runs lock-free,
    // concurrent with Add/Clear — a plain HashSet would be a torn read there.
    readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> initializedContainers = new(StringComparer.OrdinalIgnoreCase);
    Database? database;

    /// <summary>Constructs the store and wires DI-registered interceptors from <paramref name="serviceProvider"/>
    /// (so container-registered <see cref="IDocumentInterceptor"/>s fire alongside options-registered ones, and a
    /// scoped interceptor can resolve <see cref="DocumentWriteContext.Services"/>).</summary>
    public CosmosDbDocumentStore(CosmosDbDocumentStoreOptions options, IServiceProvider serviceProvider) : this(options)
    {
        this.AttachServiceProvider(serviceProvider);
        this.logging = DocumentStoreLogging.Compose(this.logging, this.Logger);
    }

    public CosmosDbDocumentStore(CosmosDbDocumentStoreOptions options)
    {
        this.options = options;
        // The same default the relational store uses: a reflection resolver up front, so query translation can resolve
        // type metadata before anything has serialized through these options (ToQueryString as the first call).
        this.jsonOptions = options.JsonSerializerOptions ?? DocumentStore.CreateDefaultJsonOptions(useReflectionFallback: true);
        this.logging = options.Logging;
        this.idCache = new IdAccessorCache(options.ResolveIdPropertyName, options.IdConverters);

        if (options.CosmosClient != null)
        {
            this.client = options.CosmosClient;
            this.ownsClient = false;
        }
        else
        {
            this.client = new CosmosClient(options.ConnectionString, new CosmosClientOptions
            {
                SerializerOptions = new CosmosSerializationOptions
                {
                    PropertyNamingPolicy = CosmosPropertyNamingPolicy.CamelCase
                }
            });
            this.ownsClient = true;
        }

        options.ResolveVersionJsonPaths(this.jsonOptions);
        options.ResolveSpatialJsonPaths(this.jsonOptions);
        options.ResolveVectorJsonPaths(this.jsonOptions);
        options.Mappings.ResolveVectorIndexKinds(VectorIndexKind.DiskAnn);
        options.ResolveFullTextJsonPaths(this.jsonOptions);
        options.ResolveComputedJsonNames(this.jsonOptions);
        DocumentConfigurationValidator.Validate(options);
    }

    public bool SupportsSpatial => this.options.Mappings.SpatialMappings.Count > 0;
    public bool SupportsVector => this.options.Mappings.VectorMappings.Count > 0;
    public bool SupportsFullText => this.options.Mappings.FullTextMappings.Count > 0;

    /// <summary>
    /// False, twice over. A unit of work here is compensating, not transactional; and "same transaction" on
    /// Cosmos DB means "same logical partition" anyway, while this store partitions by type name — so a
    /// side-effect document and the aggregate that produced it are always in different partitions and no
    /// container choice makes them atomic. Features that need that guarantee (the outbox) are gated out rather
    /// than shipped with a promise that does not hold; use <see cref="IChangeFeedDocumentStore"/> instead.
    /// </summary>
    public bool SupportsTransactions => false;

    public void Dispose()
    {
        if (this.ownsClient && !this.DisposeSuppressed)
            this.client.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (this.ownsClient && !this.DisposeSuppressed)
            this.client.Dispose();
    }

    void Log(string message) => this.logging?.Invoke(message);

    string ResolveTypeName<T>() => TypeNameResolver.Resolve(typeof(T), this.options.TypeNameResolution);

    string ResolveContainerName<T>() => this.options.ResolveContainerName(this.ResolveTypeName<T>());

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
        // A DocumentMetadata property is answered from the envelope, never stored in the body.
        => MetadataSupport.StripFromBody(
            Shiny.DocumentDb.Internal.DocumentShapes.Serialize(value, typeInfo, options),
            MetadataSupport.For(typeInfo, options));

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

    async Task<Container> GetContainerAsync<T>(CancellationToken ct)
    {
        var containerName = this.ResolveContainerName<T>();
        return await this.EnsureContainerAsync(containerName, ct).ConfigureAwait(false);
    }

    async Task<Container> EnsureContainerAsync(string containerName, CancellationToken ct)
    {
        if (this.initializedContainers.ContainsKey(containerName))
            return this.database!.GetContainer(containerName);

        await this.initSemaphore.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (this.initializedContainers.ContainsKey(containerName))
                return this.database!.GetContainer(containerName);

            if (this.database == null)
            {
                var dbResponse = await this.client.CreateDatabaseIfNotExistsAsync(
                    this.options.DatabaseName, cancellationToken: ct).ConfigureAwait(false);
                this.database = dbResponse.Database;
            }

            var containerProperties = new ContainerProperties(containerName, "/typeName")
            {
                DefaultTimeToLive = -1 // No automatic expiry
            };

            // Add spatial indexes for mapped spatial properties
            foreach (var mapping in this.options.Mappings.SpatialMappings.Values)
            {
                containerProperties.IndexingPolicy.SpatialIndexes.Add(
                    new SpatialPath { Path = $"/data/{mapping.JsonPath}/*" });
            }

            // Vector embedding policy + indexing for mapped vector properties.
            // Cosmos requires both: a VectorEmbeddingPolicy entry that declares the path,
            // dimension, and distance function; and a VectorIndexPath in the indexing policy
            // that declares the ANN index type.
            if (this.options.Mappings.VectorMappings.Count > 0)
            {
                var embeddings = new System.Collections.ObjectModel.Collection<Embedding>();
                foreach (var mapping in this.options.Mappings.VectorMappings.Values)
                {
                    embeddings.Add(new Embedding
                    {
                        Path = $"/data/{mapping.JsonPath}",
                        DataType = VectorDataType.Float32,
                        Dimensions = mapping.Dimensions,
                        DistanceFunction = mapping.Metric switch
                        {
                            VectorDistance.Cosine => DistanceFunction.Cosine,
                            VectorDistance.Euclidean => DistanceFunction.Euclidean,
                            VectorDistance.DotProduct => DistanceFunction.DotProduct,
                            _ => throw new NotSupportedException($"CosmosDB does not support {mapping.Metric} distance.")
                        }
                    });

                    containerProperties.IndexingPolicy.VectorIndexes.Add(new VectorIndexPath
                    {
                        Path = $"/data/{mapping.JsonPath}",
                        Type = mapping.IndexKind switch
                        {
                            VectorIndexKind.DiskAnn => VectorIndexType.DiskANN,
                            VectorIndexKind.Flat => VectorIndexType.Flat,
                            VectorIndexKind.QuantizedFlat => VectorIndexType.QuantizedFlat,
                            _ => VectorIndexType.DiskANN
                        }
                    });
                }
                containerProperties.VectorEmbeddingPolicy = new VectorEmbeddingPolicy(embeddings);
            }

            // Full-text policy + indexes for mapped full-text properties.
            if (this.options.Mappings.FullTextMappings.Count > 0)
            {
                var ftPaths = new System.Collections.ObjectModel.Collection<FullTextPath>();
                foreach (var mapping in this.options.Mappings.FullTextMappings.Values)
                {
                    var lang = CosmosFullTextLanguage(mapping.Language);
                    foreach (var jsonPath in mapping.JsonPaths)
                    {
                        ftPaths.Add(new FullTextPath { Path = $"/data/{jsonPath}", Language = lang });
                        containerProperties.IndexingPolicy.FullTextIndexes.Add(
                            new FullTextIndexPath { Path = $"/data/{jsonPath}" });
                    }
                }
                containerProperties.FullTextPolicy = new FullTextPolicy
                {
                    DefaultLanguage = "en-US",
                    FullTextPaths = ftPaths
                };
            }

            await this.database.CreateContainerIfNotExistsAsync(
                containerProperties, this.options.DefaultThroughput, cancellationToken: ct).ConfigureAwait(false);

            this.initializedContainers.TryAdd(containerName, 0);
            return this.database.GetContainer(containerName);
        }
        finally
        {
            this.initSemaphore.Release();
        }
    }

    static string CosmosFullTextLanguage(FullTextLanguage language) => language switch
    {
        FullTextLanguage.German => "de-DE",
        FullTextLanguage.Spanish => "es-ES",
        FullTextLanguage.French => "fr-FR",
        FullTextLanguage.Italian => "it-IT",
        FullTextLanguage.Portuguese => "pt-BR",
        FullTextLanguage.Dutch => "nl-NL",
        FullTextLanguage.Russian => "ru-RU",
        _ => "en-US"
    };

    // ── Full-text search (Cosmos DB full-text policy + FullTextScore RANK) ──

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
            ?? throw new NotSupportedException(
                $"No full-text property mapped for type '{typeof(T).Name}'. Call MapFullTextProperty<{typeof(T).Name}>() in options.");
        ArgumentException.ThrowIfNullOrEmpty(searchText);
        if (maxResults <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxResults));

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.EnsureContainerAsync(this.ResolveContainerName<T>(), cancellationToken).ConfigureAwait(false);

        var terms = FullTextMappingFactory.Tokenize(searchText);
        if (terms.Count == 0)
            return Array.Empty<FullTextResult<T>>();

        // Tokens are alphanumeric → safe to embed as Cosmos string literals.
        var termLiterals = string.Join(", ", terms.Select(t => "\"" + t + "\""));
        var paths = mapping.JsonPaths.Select(p => $"c.data.{p}").ToList();
        var contains = string.Join(" OR ", paths.Select(p => $"FullTextContainsAny({p}, {termLiterals})"));
        var scores = paths.Select(p => $"FullTextScore({p}, {termLiterals})").ToList();
        // FullTextScore is only valid in ORDER BY RANK; combine multiple fields with reciprocal rank fusion.
        var rank = scores.Count == 1 ? scores[0] : $"RRF({string.Join(", ", scores)})";

        // FullTextScore cannot be projected, so the score is synthesized from rank order; over-fetch
        // when a post-filter is present so it doesn't starve the top-N.
        var fetch = filter == null ? maxResults : maxResults * 4;
        var metadata = this.MetadataFor(typeInfo);
        var sql = $"SELECT TOP {fetch} {SelectData(metadata)} FROM c WHERE c.typeName = @typeName AND {DocumentsOnly} AND ({contains}) ORDER BY RANK {rank}";
        var queryDef = new QueryDefinition(sql).WithParameter("@typeName", typeName);

        var postFilter = filter == null ? null : ExpressionInterpreter.Interpret(filter);
        var results = new List<FullTextResult<T>>();
        var position = 0;
        using var iterator = container.GetItemQueryIterator<CosmosDocument>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });
        while (iterator.HasMoreResults && results.Count < maxResults)
        {
            var response = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            foreach (var doc in response)
            {
                var obj = this.MaterializeItem(doc, typeInfo, metadata);
                if (obj == null) continue;
                if (postFilter != null && !postFilter(obj)) continue;
                results.Add(new FullTextResult<T> { Document = obj, Score = 1.0 / ++position });
                if (results.Count >= maxResults) break;
            }
        }
        return results;
    }

    string GenerateId<T>(IdAccessor<T> accessor) where T : class
    {
        return accessor.Kind switch
        {
            IdKind.Guid => Guid.NewGuid().ToString("N"),
            IdKind.String => Guid.NewGuid().ToString(),
            IdKind.Custom => accessor.GenerateOrThrow(),
            // Int/Long auto-generation requires querying max — handled in GenerateIdAsync
            _ => throw new InvalidOperationException($"Use GenerateIdAsync for {accessor.Kind} IDs.")
        };
    }

    async Task<string> GenerateNumericIdAsync<T>(IdAccessor<T> accessor, string typeName, Container container, CancellationToken ct) where T : class
    {
        var query = new QueryDefinition($"SELECT VALUE MAX(StringToNumber(c.id)) FROM c WHERE c.typeName = @typeName AND {DocumentsOnly}")
            .WithParameter("@typeName", typeName);

        using var iterator = container.GetItemQueryIterator<long?>(query, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        long max = 0;
        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
            foreach (var val in response)
            {
                if (val.HasValue && val.Value > max)
                    max = val.Value;
            }
        }

        return (max + 1).ToString(CultureInfo.InvariantCulture);
    }

    // ── IDocumentStore ──────────────────────────────────────────────────

    public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        return new CosmosDbDocumentQuery<T>(this, typeInfo);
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
        var accessor = write.Accessor;
        document = write.Doc;

        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        // An int / long id the store generates is max + 1, which a concurrent insert can take first — the create is
        // then retried with a fresh id. A caller-supplied id that already exists is an error.
        var generated = accessor.IsDefaultId(document) && accessor.Kind is IdKind.Int or IdKind.Long;
        var id = await this.ResolveInsertIdAsync(write, async accessor => accessor.Kind is IdKind.Int or IdKind.Long
            ? await this.GenerateNumericIdAsync(accessor, typeName, container, cancellationToken).ConfigureAwait(false)
            : this.GenerateId(accessor));

        var preparedBlobs = this.PrepareBlobs(document);
        var uniqueIndexes = this.UniqueIndexesFor<T>();
        var now = DateTimeOffset.UtcNow;
        string json;
        for (var attempt = 0; ; attempt++)
        {
            versionMapping?.SetVersion(document, 1);
            json = Serialize(document, typeInfo, this.jsonOptions);
            var cosmosDoc = new CosmosDocument
            {
                Id = id,
                TypeName = typeName,
                Data = json,
                CreatedAt = FormatTimestamp(now),
                UpdatedAt = FormatTimestamp(now)
            };

            this.Log($"CosmosDB CREATE {this.ResolveContainerName<T>()} Id={id}");
            // Blobs go first (a crash orphans bytes, never dangles metadata) — except under a store-generated id, which
            // is only known to be this document's once the create lands.
            if (!generated)
                await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);

            var created = uniqueIndexes.Count == 0
                ? await TryCreateAsync(container, cosmosDoc, cancellationToken).ConfigureAwait(false)
                : await this.TryCreateWithUniqueIndexesAsync(container, cosmosDoc, this.UniqueEntriesOf(uniqueIndexes, typeName, typeInfo), cancellationToken).ConfigureAwait(false);
            if (created)
                break;
            if (!generated || attempt >= AutoIdMaxAttempts)
                throw new InvalidOperationException($"A document of type '{typeName}' with Id '{id}' already exists.");

            id = await this.GenerateNumericIdAsync(accessor, typeName, container, cancellationToken).ConfigureAwait(false);
            accessor.SetId(document, id);
        }
        if (generated)
            await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);

        this.StampWritten(document, typeInfo, now, inserted: true);
        await this.AppendHistoryAsync<T>(id, typeName, TemporalOperation.Inserted, json, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(document) ?? 1, cancellationToken).ConfigureAwait(false);
    }

    // Retries an int / long auto-id insert gets when a concurrent writer claimed the same max + 1.
    const int AutoIdMaxAttempts = 16;

    // A transactional batch is capped at 100 operations and a 2 MB request; the size budget leaves headroom for the
    // batch envelope around the serialized items.
    const int BatchMaxOperations = 100;
    const int BatchMaxBytes = 1_800_000;

    // Create that reports an id collision (409) instead of throwing.
    static async Task<bool> TryCreateAsync(Container container, CosmosDocument document, CancellationToken ct)
    {
        try
        {
            await container.CreateItemAsync(document, new PartitionKey(document.TypeName), cancellationToken: ct).ConfigureAwait(false);
            return true;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.Conflict)
        {
            return false;
        }
    }

    // The serialized size of an item as a batch carries it: the body plus the envelope fields.
    static int EstimateItemBytes(CosmosDocument doc)
        => System.Text.Encoding.UTF8.GetByteCount(doc.Data) + System.Text.Encoding.UTF8.GetByteCount(doc.Id) * 2 + doc.TypeName.Length + 256;

    // How many documents from `start` fit in one transactional batch under both the operation-count and the request-size
    // cap (always at least one — a single oversized document is left for Cosmos to reject with 413).
    static int NextBatchLength(IReadOnlyList<CosmosDocument> docs, int start)
    {
        var count = 0;
        var bytes = 0;
        while (start + count < docs.Count && count < BatchMaxOperations)
        {
            var size = EstimateItemBytes(docs[start + count]);
            if (count > 0 && bytes + size > BatchMaxBytes)
                break;
            bytes += size;
            count++;
        }
        return count;
    }

    /// <summary>
    /// Inserts the documents in Cosmos DB transactional batches of at most 100 operations and 2 MB. Each batch is atomic,
    /// but the call as a whole is not: when a later batch fails, the earlier ones stay committed (the exception reports
    /// how many). Types with blob mappings are inserted one document at a time.
    /// </summary>
    public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_insert", typeof(T).Name, () => this.BatchInsertImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    async Task<int> BatchInsertImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var accessor = this.idCache.GetOrCreate(typeInfo);
        var typeName = this.ResolveTypeName<T>();
        var versionMapping = this.options.ResolveVersionMapping(typeof(T));
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var srcList = documents as IReadOnlyList<T> ?? documents.ToList();
        if (srcList.Count == 0)
            return 0;

        // Blob sidecars are written per document (with the single Insert's ordering and id-collision handling).
        if (this.BlobMappings<T>().Count > 0)
        {
            foreach (var document in srcList)
                await this.Insert(document, typeInfo, cancellationToken).ConfigureAwait(false);
            return srcList.Count;
        }

        // Per-doc BeforeWrite before serialization.
        DocumentWriteContext[]? ctxs = null;
        if (this.HasPerDocInterceptors)
        {
            var mutable = srcList.ToList();
            ctxs = await this.RunBeforeWriteBatchAsync(mutable, typeName, cancellationToken).ConfigureAwait(false);
            srcList = mutable;
        }

        if (accessor.Kind == IdKind.String && srcList.Any(d => accessor.IsDefaultId(d)))
            throw new InvalidOperationException(
                $"Insert requires a non-empty string Id on '{typeof(T).Name}'.");

        // Which documents get a store-generated int / long id — those are regenerated if a concurrent insert takes them.
        var generated = srcList.Select(d => accessor.Kind is IdKind.Int or IdKind.Long && accessor.IsDefaultId(d)).ToArray();
        var docs = new CosmosDocument[srcList.Count];
        var now = DateTimeOffset.UtcNow;

        async Task AssignAsync(int from)
        {
            long nextInt = -1;
            for (var i = from; i < srcList.Count; i++)
            {
                var document = srcList[i];
                string id;
                if (generated[i])
                {
                    nextInt = nextInt < 0
                        ? long.Parse(await this.GenerateNumericIdAsync(accessor, typeName, container, cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture)
                        : nextInt + 1;
                    id = nextInt.ToString(CultureInfo.InvariantCulture);
                    accessor.SetId(document, id);
                }
                else if (accessor.IsDefaultId(document))
                {
                    id = this.GenerateId(accessor);
                    accessor.SetId(document, id);
                }
                else
                {
                    id = accessor.GetIdAsString(document);
                }

                versionMapping?.SetVersion(document, 1);
                docs[i] = new CosmosDocument
                {
                    Id = id,
                    TypeName = typeName,
                    Data = Serialize(document, typeInfo, this.jsonOptions),
                    CreatedAt = FormatTimestamp(now),
                    UpdatedAt = FormatTimestamp(now)
                };
            }
        }

        await AssignAsync(0).ConfigureAwait(false);
        this.Log($"CosmosDB BATCH INSERT {docs.Length} docs into {this.ResolveContainerName<T>()}");

        var totalInserted = 0;
        var uniqueIndexes = this.UniqueIndexesFor<T>();
        if (uniqueIndexes.Count > 0)
        {
            totalInserted = await this.BatchCreateWithUniqueIndexesAsync(container, typeName, docs, this.UniqueEntriesOf(uniqueIndexes, typeName, typeInfo), cancellationToken).ConfigureAwait(false);
        }
        else
        {
            // Each transactional batch (≤ 100 operations, ≤ 2 MB) is atomic on its own; across batches it is not — a
            // failing batch leaves the earlier ones committed.
            var start = 0;
            var attempt = 0;
            while (start < docs.Length)
            {
                var chunk = docs.AsSpan(start, NextBatchLength(docs, start)).ToArray();
                var batch = container.CreateTransactionalBatch(new PartitionKey(typeName));
                foreach (var doc in chunk)
                    batch.CreateItem(doc);

                using var batchResponse = await batch.ExecuteAsync(cancellationToken).ConfigureAwait(false);
                var retryIds = !batchResponse.IsSuccessStatusCode
                    && batchResponse.StatusCode == HttpStatusCode.Conflict
                    && generated.Skip(start).Take(chunk.Length).Any(g => g)
                    && attempt++ < AutoIdMaxAttempts;
                if (retryIds)
                {
                    // A store-generated id was taken by a concurrent insert; nothing of this batch was applied.
                    await AssignAsync(start).ConfigureAwait(false);
                }
                else if (!batchResponse.IsSuccessStatusCode)
                {
                    throw BatchFailed(typeName, batchResponse.StatusCode, totalInserted);
                }
                else
                {
                    totalInserted += chunk.Length;
                    start += chunk.Length;
                }
            }
        }

        for (var i = 0; i < docs.Length; i++)
        {
            this.StampWritten(srcList[i], typeInfo, now, inserted: true);
            await this.AppendHistoryAsync<T>(docs[i].Id, typeName, TemporalOperation.Inserted, docs[i].Data, cancellationToken).ConfigureAwait(false);
            if (ctxs != null)
                await this.RunAfterWriteAsync(ctxs[i], docs[i].Id, versionMapping?.GetVersion(srcList[i]) ?? 1, cancellationToken).ConfigureAwait(false);
        }

        return totalInserted;
    }

    static InvalidOperationException BatchFailed(string typeName, HttpStatusCode status, int committed)
    {
        var reason = status switch
        {
            HttpStatusCode.Conflict => "A document has an Id that already exists (or is repeated in the batch).",
            HttpStatusCode.RequestEntityTooLarge => "A document is too large for a Cosmos DB transactional batch (2 MB request limit).",
            _ => "The transactional batch was rejected."
        };
        return new InvalidOperationException(
            $"Batch insert of '{typeName}' failed with status {(int)status} ({status}). {reason} " +
            $"{committed} document(s) from earlier batches were already committed.");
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
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);
        var uniqueIndexes = this.UniqueIndexesFor<T>();
        var preparedBlobs = this.PrepareBlobs(document);

        // With unique indexes the replace is always If-Match-guarded, so the keys it claims and releases are diffed
        // against exactly the body it replaces; a concurrent write in between re-runs the read.
        var (json, updatedAt) = await this.RetryWhileDocumentChangesAsync(async () =>
        {
            // Verify exists and check version
            ItemResponse<CosmosDocument> existingResponse;
            try
            {
                existingResponse = await container.ReadItemAsync<CosmosDocument>(id, new PartitionKey(typeName), cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                throw new InvalidOperationException(
                    $"No document of type '{typeName}' with Id '{id}' was found to update.");
            }

            if (this.options.ResolveQueryFilters(typeof(T)).Count > 0)
            {
                var existingDoc = Deserialize(existingResponse.Resource.Data, typeInfo, this.jsonOptions);
                if (existingDoc == null || !this.PassesGlobalFilters(existingDoc))
                    throw new InvalidOperationException(
                        $"No document of type '{typeName}' with Id '{id}' was found to update.");
            }

            int? expectedVersion = null;
            ItemRequestOptions? requestOptions = null;
            if (versionMapping != null)
            {
                var ev = versionMapping.GetVersion(document);
                var storedNode = JsonNode.Parse(existingResponse.Resource.Data)!.AsObject();
                var storedVersion = storedNode[versionMapping.JsonPath]?.GetValue<int>() ?? 0;
                if (storedVersion != ev)
                    throw new ConcurrencyException(typeName, id, ev, storedVersion);
                versionMapping.SetVersion(document, ev + 1);
                expectedVersion = ev;

                // Native ETag precondition closes the read→replace race: if another writer commits
                // between the read above and this replace, Cosmos rejects with 412 instead of clobbering.
                requestOptions = new ItemRequestOptions { IfMatchEtag = existingResponse.ETag };
            }

            var body = Serialize(document, typeInfo, this.jsonOptions);
            var now = DateTimeOffset.UtcNow;
            var cosmosDoc = new CosmosDocument
            {
                Id = id,
                TypeName = typeName,
                Data = body,
                CreatedAt = existingResponse.Resource.CreatedAt,
                UpdatedAt = FormatTimestamp(now)
            };

            this.Log($"CosmosDB REPLACE {this.ResolveContainerName<T>()} Id={id}");
            await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: true, cancellationToken).ConfigureAwait(false);
            if (uniqueIndexes.Count == 0)
            {
                try
                {
                    await container.ReplaceItemAsync(cosmosDoc, id, new PartitionKey(typeName), requestOptions, cancellationToken).ConfigureAwait(false);
                }
                catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.PreconditionFailed)
                {
                    throw new ConcurrencyException(typeName, id, expectedVersion!.Value);
                }
            }
            else
            {
                await this.ReplaceWithUniqueIndexesAsync(container, cosmosDoc, existingResponse.Resource.Data, existingResponse.ETag,
                    this.UniqueEntriesOf(uniqueIndexes, typeName, typeInfo),
                    status => status switch
                    {
                        HttpStatusCode.PreconditionFailed when expectedVersion != null => new ConcurrencyException(typeName, id, expectedVersion.Value),
                        HttpStatusCode.PreconditionFailed => new DocumentChangedException(),
                        HttpStatusCode.NotFound => new InvalidOperationException($"No document of type '{typeName}' with Id '{id}' was found to update."),
                        _ => DocumentWriteFailed(typeName, id, status)
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            return (body, now);
        }).ConfigureAwait(false);

        this.StampWritten(document, typeInfo, updatedAt, inserted: false);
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
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);
        var preparedBlobs = this.PrepareBlobs(patch);
        var uniqueIndexes = this.UniqueIndexesFor<T>();
        var requestedVersion = versionMapping?.GetVersion(patch);

        // Both branches are guarded — the create fails when the document appeared since the read, and the merge is
        // If-Match'd — so a concurrent write re-runs the read and merge instead of being lost (and with unique indexes the
        // keys claimed and released are diffed against the body actually replaced).
        // Unlike the relational upsert, the branch taken is observable here: an insert also knows CreatedAt.
        var (writtenAt, inserted) = await this.RetryWhileDocumentChangesAsync(async () =>
        {
            if (requestedVersion != null)
                versionMapping!.SetVersion(patch, requestedVersion.Value);

            var written = DateTimeOffset.UtcNow;
            var now = FormatTimestamp(written);

            // Try to read existing
            CosmosDocument? existing = null;
            string? existingEtag = null;
            try
            {
                var response = await container.ReadItemAsync<CosmosDocument>(id, new PartitionKey(typeName), cancellationToken: cancellationToken).ConfigureAwait(false);
                existing = response.Resource;
                existingEtag = response.ETag;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                // Will insert
            }

            if (existing == null)
            {
                versionMapping?.SetVersion(patch, 1);
                var patchJson = Serialize(patch, typeInfo, this.jsonOptions);
                patchJson = this.StripMergePatch<T>(patchJson);

                var cosmosDoc = new CosmosDocument
                {
                    Id = id,
                    TypeName = typeName,
                    Data = patchJson,
                    CreatedAt = now,
                    UpdatedAt = now
                };

                this.Log($"CosmosDB UPSERT (insert) {this.ResolveContainerName<T>()} Id={id}");
                await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
                // Created concurrently since the read (409) — merge into it instead.
                if (uniqueIndexes.Count == 0 && !await TryCreateAsync(container, cosmosDoc, cancellationToken).ConfigureAwait(false))
                    throw new DocumentChangedException();
                if (uniqueIndexes.Count > 0 && !await this.TryCreateWithUniqueIndexesAsync(container, cosmosDoc, this.UniqueEntriesOf(uniqueIndexes, typeName, typeInfo), cancellationToken).ConfigureAwait(false))
                    throw new DocumentChangedException(); // created concurrently — merge into it instead
                return (written, true);
            }
            else
            {
                if (versionMapping != null)
                {
                    var expectedVersion = versionMapping.GetVersion(patch);
                    var storedNode = JsonNode.Parse(existing.Data)!.AsObject();
                    var storedVersion = storedNode[versionMapping.JsonPath]?.GetValue<int>() ?? 0;
                    if (expectedVersion > 0 && storedVersion != expectedVersion)
                        throw new ConcurrencyException(typeName, id, expectedVersion, storedVersion);
                    versionMapping.SetVersion(patch, storedVersion + 1);
                }

                var patchJson = Serialize(patch, typeInfo, this.jsonOptions);
                patchJson = this.StripMergePatch<T>(patchJson);

                var previous = existing.Data;
                existing.Data = MergeJson(previous, patchJson);
                existing.UpdatedAt = now;

                this.Log($"CosmosDB UPSERT (merge) {this.ResolveContainerName<T>()} Id={id}");
                await this.SyncBlobsAsync<T>(id, typeName, preparedBlobs, prune: false, cancellationToken).ConfigureAwait(false);
                // The merge is always If-Match the body it was computed from: a concurrent write (412) or delete (404)
                // re-runs the read — where a versioned caller whose version is now stale gets ConcurrencyException —
                // rather than being overwritten.
                if (uniqueIndexes.Count == 0)
                {
                    try
                    {
                        await container.ReplaceItemAsync(existing, id, new PartitionKey(typeName), new ItemRequestOptions { IfMatchEtag = existingEtag }, cancellationToken).ConfigureAwait(false);
                    }
                    catch (CosmosException ex) when (ex.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.NotFound)
                    {
                        throw new DocumentChangedException();
                    }
                }
                else
                {
                    await this.ReplaceWithUniqueIndexesAsync(container, existing, previous, existingEtag,
                        this.UniqueEntriesOf(uniqueIndexes, typeName, typeInfo),
                        status => status is HttpStatusCode.PreconditionFailed or HttpStatusCode.NotFound
                            ? new DocumentChangedException()
                            : DocumentWriteFailed(typeName, id, status),
                        cancellationToken).ConfigureAwait(false);
                }
                return (written, false);
            }
        }).ConfigureAwait(false);

        this.StampWritten(patch, typeInfo, writtenAt, inserted);
        await this.AppendHistoryAsync<T>(id, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
        await this.RunAfterWriteAsync(write.Context, id, versionMapping?.GetVersion(patch), cancellationToken).ConfigureAwait(false);
    }

    // CosmosDB has no cross-document transaction for heterogeneous upsert/update/delete (its unit of work
    // is a compensating tracker, not a transaction). The batch methods reuse the proven single-doc methods
    // but issue them concurrently in bounded waves — the real CosmosDB win, since parallel requests
    // parallelize RU spend. Batches are therefore best-effort, not atomic (consistent with the provider's
    // unit-of-work behaviour).
    const int CosmosBatchConcurrency = 100;

    async Task<int> RunBatchConcurrentlyAsync<TItem>(IReadOnlyList<TItem> items, Func<TItem, Task> action, CancellationToken ct)
    {
        for (var offset = 0; offset < items.Count; offset += CosmosBatchConcurrency)
        {
            ct.ThrowIfCancellationRequested();
            var end = Math.Min(offset + CosmosBatchConcurrency, items.Count);
            var wave = new List<Task>(end - offset);
            for (var i = offset; i < end; i++)
                wave.Add(action(items[i]));
            await Task.WhenAll(wave).ConfigureAwait(false);
        }
        return items.Count;
    }

    public Task<int> BatchUpsert<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_upsert", typeof(T).Name, () => this.BatchUpsertImpl(patches, jsonTypeInfo, cancellationToken), r => r);

    Task<int> BatchUpsertImpl<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var list = patches as IReadOnlyList<T> ?? patches.ToList();
        return list.Count == 0
            ? Task.FromResult(0)
            : this.RunBatchConcurrentlyAsync(list, p => this.Upsert(p, jsonTypeInfo, cancellationToken), cancellationToken);
    }

    public Task<int> BatchUpdate<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_update", typeof(T).Name, () => this.BatchUpdateImpl(documents, jsonTypeInfo, cancellationToken), r => r);

    Task<int> BatchUpdateImpl<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var list = documents as IReadOnlyList<T> ?? documents.ToList();
        return list.Count == 0
            ? Task.FromResult(0)
            : this.RunBatchConcurrentlyAsync(list, d => this.Update(d, jsonTypeInfo, cancellationToken), cancellationToken);
    }

    public Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("batch_remove", typeof(T).Name, () => this.BatchRemoveImpl<T>(ids, cancellationToken), r => r);

    async Task<int> BatchRemoveImpl<T>(IEnumerable<object> ids, CancellationToken cancellationToken) where T : class
    {
        var idList = ids as IReadOnlyList<object> ?? ids.ToList();
        if (idList.Count == 0)
            return 0;

        var removed = 0;
        for (var offset = 0; offset < idList.Count; offset += CosmosBatchConcurrency)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var end = Math.Min(offset + CosmosBatchConcurrency, idList.Count);
            var wave = new List<Task<bool>>(end - offset);
            for (var i = offset; i < end; i++)
                wave.Add(this.Remove<T>(idList[i], cancellationToken));
            foreach (var r in await Task.WhenAll(wave).ConfigureAwait(false))
                if (r) removed++;
        }
        return removed;
    }

    // Deletes a known id-list with bounded concurrency, ignoring rows that have already vanished — used by
    // Clear and the query-side ExecuteDelete in place of the old one-at-a-time loops.
    internal static async Task DeleteItemsConcurrentlyAsync(Container container, string typeName, IReadOnlyList<string> ids, CancellationToken ct)
    {
        for (var offset = 0; offset < ids.Count; offset += CosmosBatchConcurrency)
        {
            ct.ThrowIfCancellationRequested();
            var end = Math.Min(offset + CosmosBatchConcurrency, ids.Count);
            var wave = new List<Task>(end - offset);
            for (var i = offset; i < end; i++)
                wave.Add(DeleteIgnoreMissingAsync(container, ids[i], typeName, ct));
            await Task.WhenAll(wave).ConfigureAwait(false);
        }
    }

    static async Task DeleteIgnoreMissingAsync(Container container, string id, string typeName, CancellationToken ct)
    {
        try
        {
            await container.DeleteItemAsync<CosmosDocument>(id, new PartitionKey(typeName), cancellationToken: ct).ConfigureAwait(false);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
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
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        this.Log($"CosmosDB SET PROPERTY {this.ResolveContainerName<T>()} Id={resolvedId} Path={jsonPath}");
        var written = await this.RewriteDataAsync(container, typeName, resolvedId, this.GlobalFilterAdmission(typeInfo), data =>
        {
            var node = JsonNode.Parse(data)!.AsObject();
            Shiny.DocumentDb.Internal.JsonUpdateApplier.Apply(node, jsonPath, value, this.jsonOptions);
            return node.ToJsonString();
        }, typeInfo, cancellationToken).ConfigureAwait(false);

        if (written)
            await this.AppendHistoryAsync<T>(resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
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
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        this.Log($"CosmosDB REMOVE PROPERTY {this.ResolveContainerName<T>()} Id={resolvedId} Path={jsonPath}");
        var written = await this.RewriteDataAsync(container, typeName, resolvedId, this.GlobalFilterAdmission(typeInfo), data =>
        {
            var node = JsonNode.Parse(data)!.AsObject();
            RemoveNestedProperty(node, jsonPath);
            return node.ToJsonString();
        }, typeInfo, cancellationToken).ConfigureAwait(false);

        if (written)
            await this.AppendHistoryAsync<T>(resolvedId, typeName, TemporalOperation.Updated, null, cancellationToken).ConfigureAwait(false);
        return written;
    }

    public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get", typeof(T).Name, () => this.GetImpl(id, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<T?> GetImpl<T>(object id, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        this.Log($"CosmosDB READ {this.ResolveContainerName<T>()} Id={resolvedId}");
        try
        {
            var response = await container.ReadItemAsync<CosmosDocument>(resolvedId, new PartitionKey(typeName), cancellationToken: cancellationToken).ConfigureAwait(false);
            var doc = this.MaterializeItem(response.Resource, typeInfo, this.MetadataFor(typeInfo));
            if (doc != null && !this.PassesGlobalFilters(doc))
                return null;
            return doc;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
    }

    public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("get_diff", typeof(T).Name, () => this.GetDiffImpl(id, modified, jsonTypeInfo, cancellationToken), r => r is null ? 0 : 1);

    async Task<JsonPatchDocument<T>?> GetDiffImpl<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var resolvedId = this.idCache.GetOrCreate(typeInfo).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        try
        {
            var response = await container.ReadItemAsync<CosmosDocument>(resolvedId, new PartitionKey(typeName), cancellationToken: cancellationToken).ConfigureAwait(false);
            // A document hidden by a global query filter has no diff, as it has no Get.
            var current = this.MaterializeItem(response.Resource, typeInfo, this.MetadataFor(typeInfo));
            if (current == null || !this.PassesGlobalFilters(current))
                return null;
            var originalJson = response.Resource.Data;
            var modifiedJson = Serialize(modified, typeInfo, this.jsonOptions);
            return JsonDiff.CreatePatch<T>(originalJson, modifiedJson, this.jsonOptions);
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
    }

    public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("query", typeof(T).Name, () => this.QueryImpl(whereClause, jsonTypeInfo, parameters, cancellationToken), r => r.Count);

    async Task<IReadOnlyList<T>> QueryImpl<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo, object? parameters, CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var sql = $"SELECT {SelectData(this.MetadataFor(typeInfo))} FROM c WHERE c.typeName = @typeName AND {DocumentsOnly} AND ({whereClause})";
        var queryDef = new QueryDefinition(sql).WithParameter("@typeName", typeName);
        BindParameters(queryDef, parameters);

        this.Log(sql);
        return await ExecuteQueryAsync(container, queryDef, typeName, typeInfo, cancellationToken).ConfigureAwait(false);
    }

    public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.TrackStream("query_stream", typeof(T).Name, this.QueryStreamImpl(whereClause, jsonTypeInfo, parameters, cancellationToken), cancellationToken);

    async IAsyncEnumerable<T> QueryStreamImpl<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo, object? parameters, [EnumeratorCancellation] CancellationToken cancellationToken) where T : class
    {
        var typeInfo = this.FindTypeInfo(jsonTypeInfo);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var metadata = this.MetadataFor(typeInfo);
        var sql = $"SELECT {SelectData(metadata)} FROM c WHERE c.typeName = @typeName AND {DocumentsOnly} AND ({whereClause})";
        var queryDef = new QueryDefinition(sql).WithParameter("@typeName", typeName);
        BindParameters(queryDef, parameters);

        this.Log(sql);
        using var iterator = container.GetItemQueryIterator<CosmosDocument>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            foreach (var doc in response)
            {
                var result = this.MaterializeItem(doc, typeInfo, metadata);
                if (result != null)
                    yield return result;
            }
        }
    }

    public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("count", typeof(T).Name, () => this.CountImpl<T>(whereClause, parameters, cancellationToken), r => r);

    async Task<int> CountImpl<T>(string? whereClause, object? parameters, CancellationToken cancellationToken) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var sql = new System.Text.StringBuilder($"SELECT VALUE COUNT(1) FROM c WHERE c.typeName = @typeName AND {DocumentsOnly}");
        if (!string.IsNullOrWhiteSpace(whereClause))
            sql.Append($" AND ({whereClause})");

        // Global query filters narrow the count exactly as they narrow Query<T>(): each is translated into the WHERE.
        // Their parameters start at a high ordinal so they never collide with the caller's where-clause parameters.
        var filterParams = new Dictionary<string, object?>();
        var typeInfo = this.FindTypeInfo<T>(null);
        foreach (var filter in this.options.ResolveQueryFilters(typeof(T)))
        {
            var (filterSql, ps) = CosmosExpressionVisitor.Translate((Expression<Func<T, bool>>)filter.Predicate, this.jsonOptions, typeInfo, this.options.Mappings.SpatialJsonPathsFor(typeof(T)), GlobalFilterParameterStart + filterParams.Count);
            sql.Append($" AND ({filterSql})");
            foreach (var kv in ps)
                filterParams[kv.Key] = kv.Value;
        }

        var queryDef = new QueryDefinition(sql.ToString()).WithParameter("@typeName", typeName);
        BindParameters(queryDef, parameters);
        foreach (var kv in filterParams)
            queryDef.WithParameter(kv.Key, kv.Value);

        this.Log(sql.ToString());
        return (int)await this.ExecuteCountQueryAsync(container, queryDef, typeName, cancellationToken).ConfigureAwait(false);
    }

    const int GlobalFilterParameterStart = 10_000;

    public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("remove", typeof(T).Name, () => this.RemoveImpl<T>(id, cancellationToken), r => r ? 1 : 0);

    async Task<bool> RemoveImpl<T>(object id, CancellationToken cancellationToken) where T : class
    {
        var resolvedId = this.idCache.GetOrCreate<T>(null).ResolveId(id);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var write = await this.BeginWriteAsync<T>(DocumentOperation.Delete, null, id, null, cancellationToken).ConfigureAwait(false);
        if (!write.Proceed)
            return write.CancelResult;

        if (this.options.ResolveQueryFilters(typeof(T)).Count > 0)
        {
            // Read first; if the doc fails the filter, do not delete.
            CosmosDocument? existing;
            try
            {
                var resp = await container.ReadItemAsync<CosmosDocument>(resolvedId, new PartitionKey(typeName), cancellationToken: cancellationToken).ConfigureAwait(false);
                existing = resp.Resource;
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                return false;
            }
            var doc = Deserialize<T>(existing.Data, null, this.jsonOptions);
            if (doc == null || !this.PassesGlobalFilters(doc))
                return false;
        }

        this.Log($"CosmosDB DELETE {this.ResolveContainerName<T>()} Id={resolvedId}");
        try
        {
            await container.DeleteItemAsync<CosmosDocument>(resolvedId, new PartitionKey(typeName), cancellationToken: cancellationToken).ConfigureAwait(false);
            if (this.UniqueIndexesFor<T>().Count > 0)
                await this.ReleaseReservationsOwnedByAsync(container, typeName, [resolvedId], cancellationToken).ConfigureAwait(false);
            await this.DeleteBlobsAsync<T>(resolvedId, typeName, cancellationToken).ConfigureAwait(false);
            await this.AppendHistoryAsync<T>(resolvedId, typeName, TemporalOperation.Removed, null, cancellationToken).ConfigureAwait(false);
            await this.RunAfterWriteAsync(write.Context, id, null, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }
    }

    public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class
        => this.Tracker.Track("clear", typeof(T).Name, () => this.ClearImpl<T>(cancellationToken), r => r);

    async Task<int> ClearImpl<T>(CancellationToken cancellationToken) where T : class
    {
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);
        var hasFilters = this.options.ResolveQueryFilters(typeof(T)).Count > 0;

        var bulkCtx = this.NewBulkContext<T>(DocumentOperation.Clear, typeName);
        if (!await this.RunBeforeBulkAsync(bulkCtx, cancellationToken).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        // Query all IDs, then delete each
        var sql = hasFilters
            ? $"SELECT c.id, c.data FROM c WHERE c.typeName = @typeName AND {DocumentsOnly}"
            : $"SELECT c.id FROM c WHERE c.typeName = @typeName AND {DocumentsOnly}";
        var queryDef = new QueryDefinition(sql).WithParameter("@typeName", typeName);

        this.Log($"CosmosDB CLEAR {this.ResolveContainerName<T>()}");
        var ids = new List<string>();
        using var iterator = container.GetItemQueryIterator<CosmosDocument>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            foreach (var d in response)
            {
                if (hasFilters)
                {
                    var doc = Deserialize<T>(d.Data, null, this.jsonOptions);
                    if (doc == null || !this.PassesGlobalFilters(doc))
                        continue;
                }
                ids.Add(d.Id);
            }
        }

        await DeleteItemsConcurrentlyAsync(container, typeName, ids, cancellationToken).ConfigureAwait(false);
        if (this.UniqueIndexesFor<T>().Count > 0)
            await this.ReleaseReservationsOwnedByAsync(container, typeName, ids, cancellationToken).ConfigureAwait(false);

        await this.RunAfterBulkAsync(bulkCtx, ids.Count, cancellationToken).ConfigureAwait(false);
        return ids.Count;
    }

    /// <inheritdoc />

    Task IUnitOfWorkEngine.RunUnitAsync(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
        => this.Tracker.Track("transaction", "(transaction)", () => this.RunUnitImpl(work, cancellationToken));

    async Task RunUnitImpl(Func<IDocumentStore, CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        var tracker = new CosmosDbTransactionalStore(this);
        try
        {
            await work(tracker, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await tracker.RollbackAsync(cancellationToken).ConfigureAwait(false);
            throw;
        }
    }

    // ── Native change feed: Cosmos Change Feed (latest-version pull model) ──

    /// <inheritdoc />
    /// <remarks>
    /// Uses the latest-version change feed scoped to the type's partition. It delivers created and
    /// modified documents (with the full body) but not deletes, and does not distinguish inserts
    /// from updates — every change is reported as <see cref="DocumentChangeType.Updated"/>.
    /// </remarks>
    public async Task<IAsyncDisposable> SubscribeChanges<T>(
        Func<DocumentChange<T>, CancellationToken, Task> onChange,
        CancellationToken cancellationToken = default) where T : class
    {
        ArgumentNullException.ThrowIfNull(onChange);
        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);
        var feedRange = FeedRange.FromPartitionKey(new PartitionKey(typeName));
        return new ChangeFeedSubscription(cancellationToken,
            token => this.RunChangeFeedAsync(container, feedRange, typeInfo, onChange, token));
    }

    async Task RunChangeFeedAsync<T>(
        Container container,
        FeedRange feedRange,
        JsonTypeInfo<T>? typeInfo,
        Func<DocumentChange<T>, CancellationToken, Task> onChange,
        CancellationToken token) where T : class
    {
        // The latest-version feed delivers the whole item, envelope included, so a change is stamped like a read.
        var metadata = this.MetadataFor(typeInfo);
        var idleDelay = TimeSpan.FromSeconds(2);
        var start = ChangeFeedStartFrom.Now(feedRange);
        string? continuation = null;
        var failures = 0;

        try
        {
            while (!token.IsCancellationRequested)
            {
                // A transient failure recreates the iterator from the last continuation token, so no change between the
                // failure and the resume is skipped (or delivered twice).
                using var iterator = container.GetChangeFeedIterator<CosmosDocument>(
                    continuation == null ? start : ChangeFeedStartFrom.ContinuationToken(continuation),
                    ChangeFeedMode.LatestVersion);
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        var response = await ReadChangesAsync(iterator, token).ConfigureAwait(false);
                        failures = 0;
                        if (response == null)
                        {
                            await Task.Delay(idleDelay, token).ConfigureAwait(false);
                        }
                        else
                        {
                            // Unique-index reservations share the partition but carry no body — they are not document changes.
                            foreach (var doc in response.Where(d => d.Data != null))
                                await this.DeliverChangeAsync(doc, typeInfo, metadata, onChange, token).ConfigureAwait(false);
                            continuation = response.ContinuationToken;
                        }
                    }
                }
                catch (Exception ex) when (IsTransient(ex) && !token.IsCancellationRequested)
                {
                    failures++;
                    var backoff = TimeSpan.FromMilliseconds(Math.Min(30_000, 500 * Math.Pow(2, Math.Min(failures, 6))));
                    this.Log($"CosmosDB change feed on {container.Id} failed transiently ({ex.Message}); resuming in {backoff.TotalSeconds:0.#}s.");
                    await Task.Delay(backoff, token).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception ex)
        {
            this.Log($"CosmosDB change feed on {container.Id} stopped: {ex}");
            throw;
        }
    }

    // One page of changes, or null when there is nothing new yet (304).
    static async Task<FeedResponse<CosmosDocument>?> ReadChangesAsync(FeedIterator<CosmosDocument> iterator, CancellationToken token)
    {
        try
        {
            var response = await iterator.ReadNextAsync(token).ConfigureAwait(false);
            return response.StatusCode == HttpStatusCode.NotModified ? null : response;
        }
        catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotModified)
        {
            return null;
        }
    }

    // A handler that throws does not end the subscription: the failure is logged and the feed moves on.
    async Task DeliverChangeAsync<T>(
        CosmosDocument doc,
        JsonTypeInfo<T>? typeInfo,
        DocumentMetadataAccessor? metadata,
        Func<DocumentChange<T>, CancellationToken, Task> onChange,
        CancellationToken token) where T : class
    {
        try
        {
            var document = this.MaterializeItem(doc, typeInfo, metadata);
            await onChange(
                new DocumentChange<T> { ChangeType = DocumentChangeType.Updated, Id = doc.Id, Document = document },
                token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            this.Log($"CosmosDB change feed handler failed for {typeof(T).Name} '{doc.Id}': {ex}");
        }
    }

    // Throttling, timeouts, unavailability and gone/retry-with are worth resuming after; anything else ends the feed.
    static bool IsTransient(Exception ex) => ex switch
    {
        CosmosException c => c.StatusCode is HttpStatusCode.TooManyRequests or HttpStatusCode.RequestTimeout
            or HttpStatusCode.ServiceUnavailable or HttpStatusCode.Gone or HttpStatusCode.InternalServerError
            || (int)c.StatusCode == 449,
        HttpRequestException or TimeoutException => true,
        _ => false
    };

    // ── Spatial queries ──────────────────────────────────────────────────

    public async Task<IReadOnlyList<SpatialResult<T>>> WithinRadius<T>(
        GeoPoint center,
        double radiusMeters,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        var mapping = this.options.ResolveSpatialMapping(typeof(T))
            ?? throw new NotSupportedException($"No spatial property mapped for type '{typeof(T).Name}'. Call MapSpatialProperty<{typeof(T).Name}>() in options.");

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var geoJsonPoint = $"{{\"type\":\"Point\",\"coordinates\":[{center.Longitude.ToString(CultureInfo.InvariantCulture)},{center.Latitude.ToString(CultureInfo.InvariantCulture)}]}}";

        var sql = new StringBuilder();
        sql.Append($"SELECT {SelectData(this.MetadataFor(typeInfo))} FROM c WHERE c.typeName = @typeName AND {DocumentsOnly} AND ST_DISTANCE({DataPath(mapping.JsonPath)}, {geoJsonPoint}) <= @radius");

        var queryDef = new QueryDefinition(string.Empty);
        Dictionary<string, object?>? filterParams = null;

        if (filter != null)
        {
            var translated = CosmosExpressionVisitor.Translate(filter, this.jsonOptions, typeInfo, this.options.Mappings.SpatialJsonPathsFor(typeof(T)));
            sql.Append($" AND ({translated.sql})");
            filterParams = translated.parameters;
        }

        queryDef = new QueryDefinition(sql.ToString())
            .WithParameter("@typeName", typeName)
            .WithParameter("@radius", radiusMeters);

        if (filterParams != null)
        {
            foreach (var kvp in filterParams)
                queryDef.WithParameter(kvp.Key, kvp.Value);
        }

        this.Log(sql.ToString());
        var docs = await this.ExecuteQueryAsync(container, queryDef, typeName, typeInfo, cancellationToken).ConfigureAwait(false);

        var results = new List<SpatialResult<T>>();
        foreach (var doc in docs)
        {
            var stored = mapping.ResolveGeometry(doc);
            if (stored is not null)
            {
                var distance = Internal.Spatial.GeoDistance.PointToGeometry(center, stored);
                results.Add(new SpatialResult<T> { Document = doc, DistanceMeters = distance });
            }
        }

        results.Sort((a, b) => a.DistanceMeters.CompareTo(b.DistanceMeters));
        return results;
    }

    public async Task<IReadOnlyList<T>> WithinBoundingBox<T>(
        GeoBoundingBox box,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        var mapping = this.options.ResolveSpatialMapping(typeof(T))
            ?? throw new NotSupportedException($"No spatial property mapped for type '{typeof(T).Name}'. Call MapSpatialProperty<{typeof(T).Name}>() in options.");

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var polygon = string.Format(
            CultureInfo.InvariantCulture,
            "{{\"type\":\"Polygon\",\"coordinates\":[[[{0},{1}],[{2},{1}],[{2},{3}],[{0},{3}],[{0},{1}]]]}}",
            box.MinLongitude, box.MinLatitude, box.MaxLongitude, box.MaxLatitude);

        var sql = new StringBuilder();
        sql.Append($"SELECT {SelectData(this.MetadataFor(typeInfo))} FROM c WHERE c.typeName = @typeName AND {DocumentsOnly} AND ST_WITHIN({DataPath(mapping.JsonPath)}, {polygon})");

        Dictionary<string, object?>? filterParams = null;
        if (filter != null)
        {
            var translated = CosmosExpressionVisitor.Translate(filter, this.jsonOptions, typeInfo, this.options.Mappings.SpatialJsonPathsFor(typeof(T)));
            sql.Append($" AND ({translated.sql})");
            filterParams = translated.parameters;
        }

        var queryDef = new QueryDefinition(sql.ToString())
            .WithParameter("@typeName", typeName);

        if (filterParams != null)
        {
            foreach (var kvp in filterParams)
                queryDef.WithParameter(kvp.Key, kvp.Value);
        }

        this.Log(sql.ToString());
        return await this.ExecuteQueryAsync(container, queryDef, typeName, typeInfo, cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<SpatialResult<T>>> NearestNeighbors<T>(
        GeoPoint center,
        int count,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
    {
        var mapping = this.options.ResolveSpatialMapping(typeof(T))
            ?? throw new NotSupportedException($"No spatial property mapped for type '{typeof(T).Name}'. Call MapSpatialProperty<{typeof(T).Name}>() in options.");

        var typeInfo = this.FindTypeInfo<T>(null);
        var typeName = this.ResolveTypeName<T>();
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        var geoJsonPoint = $"{{\"type\":\"Point\",\"coordinates\":[{center.Longitude.ToString(CultureInfo.InvariantCulture)},{center.Latitude.ToString(CultureInfo.InvariantCulture)}]}}";

        var sql = new StringBuilder();
        sql.Append($"SELECT {SelectData(this.MetadataFor(typeInfo))} FROM c WHERE c.typeName = @typeName AND {DocumentsOnly}");

        Dictionary<string, object?>? filterParams = null;
        if (filter != null)
        {
            var translated = CosmosExpressionVisitor.Translate(filter, this.jsonOptions, typeInfo, this.options.Mappings.SpatialJsonPathsFor(typeof(T)));
            sql.Append($" AND ({translated.sql})");
            filterParams = translated.parameters;
        }

        sql.Append($" ORDER BY ST_DISTANCE({DataPath(mapping.JsonPath)}, {geoJsonPoint})");
        sql.Append(" OFFSET 0 LIMIT @count");

        var queryDef = new QueryDefinition(sql.ToString())
            .WithParameter("@typeName", typeName)
            .WithParameter("@count", count);

        if (filterParams != null)
        {
            foreach (var kvp in filterParams)
                queryDef.WithParameter(kvp.Key, kvp.Value);
        }

        this.Log(sql.ToString());
        var docs = await this.ExecuteQueryAsync(container, queryDef, typeName, typeInfo, cancellationToken).ConfigureAwait(false);

        var results = new List<SpatialResult<T>>();
        foreach (var doc in docs)
        {
            var stored = mapping.ResolveGeometry(doc);
            if (stored is not null)
            {
                var distance = Internal.Spatial.GeoDistance.PointToGeometry(center, stored);
                results.Add(new SpatialResult<T> { Document = doc, DistanceMeters = distance });
            }
        }

        return results;
    }

    public Task<IReadOnlyList<VectorResult<T>>> NearestVectors<T>(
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
        var container = await this.GetContainerAsync<T>(cancellationToken).ConfigureAwait(false);

        // Build a [1,2,3] literal for the embedded vector — Cosmos SQL accepts JSON-array
        // literals as the query vector for VectorDistance().
        var queryLiteral = new StringBuilder();
        queryLiteral.Append('[');
        var span = query.Span;
        for (var i = 0; i < span.Length; i++)
        {
            if (i > 0) queryLiteral.Append(',');
            queryLiteral.Append(span[i].ToString("R", CultureInfo.InvariantCulture));
        }
        queryLiteral.Append(']');

        var distExpr = $"VectorDistance(c.data.{mapping.JsonPath}, {queryLiteral})";

        var sql = new StringBuilder();
        var metadata = this.MetadataFor(typeInfo);
        sql.Append($"SELECT TOP @k {SelectData(metadata)}, {distExpr} AS score FROM c WHERE c.typeName = @typeName AND {DocumentsOnly}");

        Dictionary<string, object?>? filterParams = null;
        if (filter != null)
        {
            var translated = CosmosExpressionVisitor.Translate(filter, this.jsonOptions, typeInfo, this.options.Mappings.SpatialJsonPathsFor(typeof(T)));
            sql.Append($" AND ({translated.sql})");
            filterParams = translated.parameters;
        }

        sql.Append($" ORDER BY {distExpr}");

        var queryDef = new QueryDefinition(sql.ToString())
            .WithParameter("@typeName", typeName)
            .WithParameter("@k", k);

        if (filterParams != null)
            foreach (var kvp in filterParams)
                queryDef.WithParameter(kvp.Key, kvp.Value);

        this.Log(sql.ToString());

        // ExecuteQueryAsync materializes documents only; the score column is lost by that path.
        // Run a tailored read here that captures both.
        var results = new List<VectorResult<T>>();
        using var iterator = container.GetItemQueryStreamIterator(queryDef,
            requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey(typeName) });

        while (iterator.HasMoreResults)
        {
            using var response = await iterator.ReadNextAsync(cancellationToken).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            using var reader = new StreamReader(response.Content);
            var json = await reader.ReadToEndAsync(cancellationToken).ConfigureAwait(false);

            using var jdoc = JsonDocument.Parse(json);
            if (!jdoc.RootElement.TryGetProperty("Documents", out var docs))
                continue;
            foreach (var row in docs.EnumerateArray())
            {
                if (!row.TryGetProperty("data", out var dataEl))
                    continue;
                var doc = this.MaterializeStamped(dataEl.GetRawText(), StringProperty(row, "createdAt"), StringProperty(row, "updatedAt"), typeInfo, metadata);
                if (doc == null) continue;
                float score = float.NaN;
                if (row.TryGetProperty("score", out var s) && s.ValueKind == JsonValueKind.Number)
                    score = s.GetSingle();
                results.Add(new VectorResult<T> { Document = doc, Score = score });
            }
        }
        return results;
    }


    static void RemoveNestedProperty(JsonObject node, string path)
    {
        var parts = path.Split('.');
        var current = node;
        for (var i = 0; i < parts.Length - 1; i++)
        {
            var next = current[parts[i]];
            if (next is JsonObject obj)
                current = obj;
            else
                return;
        }
        current.Remove(parts[^1]);
    }

    // ── Internal helpers used by CosmosDbDocumentQuery ──────────────────

    internal async Task<IReadOnlyList<T>> ExecuteQueryAsync<T>(
        Container container,
        QueryDefinition queryDef,
        string typeName,
        JsonTypeInfo<T>? typeInfo,
        CancellationToken ct) where T : class
    {
        var results = new List<T>();
        var metadata = this.MetadataFor(typeInfo);
        using var iterator = container.GetItemQueryIterator<CosmosDocument>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
            foreach (var doc in response)
            {
                var result = this.MaterializeItem(doc, typeInfo, metadata);
                if (result != null)
                    results.Add(result);
            }
        }

        return results.AsReadOnly();
    }

    /// <summary>
    /// The raw-JSON twin of <see cref="ExecuteQueryAsync"/>. <see cref="CosmosDocument.Data"/> is already the
    /// persisted body (<see cref="RawJsonConverter"/> keeps it as JSON text rather than reparsing it), so the
    /// raw terminals hand it straight back — nothing is deserialized and nothing is re-serialized.
    /// </summary>
    internal async IAsyncEnumerable<string> ExecuteRawQueryAsync(
        Container container,
        QueryDefinition queryDef,
        string typeName,
        [EnumeratorCancellation] CancellationToken ct)
    {
        using var iterator = container.GetItemQueryIterator<CosmosDocument>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
            foreach (var doc in response)
            {
                if (doc.Data != null)
                    yield return doc.Data;
            }
        }
    }

    internal async Task<long> ExecuteCountQueryAsync(
        Container container,
        QueryDefinition queryDef,
        string typeName,
        CancellationToken ct)
    {
        using var iterator = container.GetItemQueryIterator<long>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        // Every page is drained: Cosmos may answer an aggregate with empty or partial pages before the last one, so the
        // partial counts are summed rather than trusting the first page.
        long total = 0;
        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
            total += response.Sum();
        }
        return total;
    }

    internal async Task<double> ExecuteScalarDoubleQueryAsync(
        Container container,
        QueryDefinition queryDef,
        string typeName,
        CancellationToken ct)
    {
        using var iterator = container.GetItemQueryIterator<double>(queryDef, requestOptions: new QueryRequestOptions
        {
            PartitionKey = new PartitionKey(typeName)
        });

        return await DrainScalarAsync(iterator, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The single value of a scalar aggregate query (<c>SELECT VALUE MAX(…)</c> and friends), draining every page — the
    /// value can arrive after empty pages. Default when the query produced no value (an aggregate over no rows).
    /// </summary>
    internal static async Task<TValue> DrainScalarAsync<TValue>(FeedIterator<TValue> iterator, CancellationToken ct)
    {
        var values = new List<TValue>();
        while (iterator.HasMoreResults)
        {
            var response = await iterator.ReadNextAsync(ct).ConfigureAwait(false);
            values.AddRange(response);
        }
        return values.Count == 0 ? default! : values[^1];
    }

    internal Task<Container> GetContainerForTypeAsync<T>(CancellationToken ct) => this.GetContainerAsync<T>(ct);
    /// <summary>Everything the shared query base needs from this store, built once per root query. Computed
    /// properties are applied by the query after each fetch, so they are not wired in here.</summary>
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
    internal string ResolveContainerNameFor<T>() => this.ResolveContainerName<T>();
    internal JsonSerializerOptions JsonOptions => this.jsonOptions;
    internal InterceptorPipeline InterceptorPipeline => this.options.Interceptors;
    internal CosmosDbDocumentStoreOptions Options => this.options;

    // Global query filters apply to by-id property writes on every other provider; enforce them here too, or a
    // document hidden by a filter (a soft-deleted one, say) stays writable through the back door.
    Func<string, bool>? GlobalFilterAdmission<T>(JsonTypeInfo<T>? typeInfo) where T : class
    {
        if (this.options.ResolveQueryFilters(typeof(T)).Count == 0)
            return null;

        return data =>
        {
            var current = Deserialize(data, typeInfo, this.jsonOptions);
            return current != null && this.PassesGlobalFilters(current);
        };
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

    // ── Private helpers ────────────────────────────────────────────────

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

    [UnconditionalSuppressMessage("Trimming", "IL2075",
        Justification = "Reflection over an anonymous-type parameter bag. DAM cannot be applied to an object "
                      + "parameter (IL2098), so this branch is genuinely not trim-safe: under trimming/AOT pass the "
                      + "IDictionary<string, object?> overload, which takes the fully-analyzable path above.")]
    static void BindParameters(QueryDefinition queryDef, object? parameters)
    {
        if (parameters is null)
            return;

        if (parameters is IDictionary<string, object> dict)
        {
            foreach (var kv in dict)
                queryDef.WithParameter(kv.Key.StartsWith('@') ? kv.Key : $"@{kv.Key}", kv.Value);
            return;
        }

        foreach (var prop in parameters.GetType().GetProperties())
        {
            var name = prop.Name.StartsWith('@') ? prop.Name : $"@{prop.Name}";
            queryDef.WithParameter(name, prop.GetValue(parameters));
        }
    }

    // ── Compensating transaction wrapper ────────────────────────────────

    sealed class CosmosDbTransactionalStore(CosmosDbDocumentStore inner) : CompensatingStore
    {
        protected override IDocumentStore Inner => inner;

        public override async Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default)
        {
            await inner.Insert(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            var accessor = inner.idCache.GetOrCreate(inner.FindTypeInfo(jsonTypeInfo));
            this.TrackInsert(inner.ResolveTypeName<T>(), accessor.GetIdAsString(document));
        }

        protected override async Task DeleteTrackedAsync(string typeName, string id, CancellationToken ct)
        {
            var container = await inner.EnsureContainerAsync(inner.options.ResolveContainerName(typeName), ct).ConfigureAwait(false);
            await container.DeleteItemAsync<CosmosDocument>(id, new PartitionKey(typeName), cancellationToken: ct).ConfigureAwait(false);
            if (inner.UniqueIndexesFor(typeName).Count > 0)
                await inner.ReleaseReservationsOwnedByAsync(container, typeName, [id], ct).ConfigureAwait(false);
        }
    }
}
