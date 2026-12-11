using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace Shiny.DocumentDb;

public interface IDocumentStore
{
    /// <summary>
    /// The System.Text.Json options this store actually serializes documents with - the ones handed to its options
    /// class, or the defaults it built when none were. A feature that has to agree with the store's JSON (a sync
    /// bridge, an export) reads it here instead of knowing which provider's options type to resolve.
    /// </summary>
    /// <remarks>
    /// Every built-in store returns its own options. A custom store that doesn't override this gets
    /// <see cref="DocumentStoreDefaults.JsonSerializerOptions"/>; override it if the store serializes with anything else.
    /// </remarks>
    JsonSerializerOptions JsonSerializerOptions => DocumentStoreDefaults.JsonSerializerOptions;

    // ── JSON collections (raw JSON, keyed by name or by type) ───────────
    // Supported on the relational providers (SQLite, SQLCipher, MySQL, MariaDB, SQL Server, PostgreSQL,
    // CockroachDB, Oracle, DuckDB) plus LiteDB and IndexedDB. The document-native and key-partitioned
    // providers throw until a later cut. Both methods default to NotSupportedException so a provider opts in
    // by overriding, mirroring the spatial/vector/full-text APIs.

    /// <summary>
    /// Opens a <b>schema-free</b> JSON collection addressed by name. Documents are plain
    /// <see cref="JsonObject"/>s with no CLR type and no registered mappings, and are queried with the string
    /// grammar only.
    /// </summary>
    /// <param name="name">
    /// The collection name, matching <c>^[A-Za-z_][A-Za-z0-9_]{0,127}$</c>. Becomes the row's
    /// <c>TypeName</c>, so a schema-free collection shares a table with typed documents without either
    /// seeing the other.
    /// </param>
    /// <param name="idProperty">
    /// The JSON property holding the id. Read case-insensitively, written verbatim. Two collections may
    /// legitimately disagree, which is why this is per-collection rather than a store option.
    /// </param>
    IJsonDocumentCollection Collection(string name, string idProperty = "id")
        => throw new NotSupportedException("JSON collections are not supported by this provider.");

    /// <summary>
    /// Opens a <b>late-bound</b> JSON view over a registered document type — raw JSON bodies, but the full
    /// write pipeline. The body is stored AS-IS (property names must match the type's serialized shape) and
    /// tenancy, temporal history, versioning/CAS, spatial/vector/blob sidecars, interceptors and change
    /// notifications all apply, with query paths resolving through the type's metadata.
    /// </summary>
    /// <param name="type">A registered document type. Resolves the table, type name and every mapping.</param>
    IJsonDocumentCollection Collection(Type type)
        => throw new NotSupportedException("JSON collections are not supported by this provider.");

    /// <summary>
    /// Returns a fluent query builder for the specified type.
    /// </summary>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class;

    /// <summary>
    /// Inserts a new document. The document must have a public Id property (Guid, int, long, or string).
    /// For Guid, int, and long, if the Id is the default value it will be auto-generated.
    /// For string, a default (null/empty) Id will throw <see cref="InvalidOperationException"/>.
    /// If a document with the same Id already exists, throws <see cref="InvalidOperationException"/>.
    /// </summary>
    /// <param name="document">The document to insert.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Inserts multiple documents in a single transaction with command reuse for optimal performance.
    /// Auto-generates IDs for Guid, int, and long Id types. String Ids must be pre-set on every document.
    /// If any document fails (e.g. duplicate Id), the entire batch is rolled back.
    /// </summary>
    /// <param name="documents">The documents to insert.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    /// <returns>The number of documents inserted.</returns>
    Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Updates an existing document by replacing it entirely. The document must have a non-default Id.
    /// If the document is not found, throws <see cref="InvalidOperationException"/>.
    /// </summary>
    /// <param name="document">The document to update. Must have a non-default Id.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Upserts a document using RFC 7396 JSON Merge Patch. The document must have a non-default Id.
    /// If the document exists, the patch is deep-merged into the existing JSON; if it doesn't exist, the patch is inserted as-is.
    /// </summary>
    /// <param name="patch">The patch document to merge. Must have a non-default Id.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    Task Upsert<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Updates an existing document (must have a non-default Id; throws if not found). When
    /// <paramref name="patch"/> is <c>false</c> the stored body is replaced wholesale (same as
    /// <see cref="Update{T}(T, JsonTypeInfo{T}, CancellationToken)"/>); when <c>true</c> the document is
    /// RFC 7396 deep-merged into the stored one (null properties on the incoming document are ignored, so only
    /// the present, non-null fields change). For a typed object, a genuine partial update needs the type to
    /// omit unset fields (<c>JsonIgnoreCondition.WhenWritingNull/Default</c>) or the late-bound JSON lane.
    /// </summary>
    /// <remarks>Merge (<paramref name="patch"/> = true) is implemented by the relational providers; other
    /// stores throw <see cref="NotSupportedException"/> for it. Replace (patch = false) works everywhere.</remarks>
    Task Update<T>(T document, bool patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => patch
            ? throw new NotSupportedException("Update(patch: true) — RFC 7396 merge on update — is not supported by this provider. Use a relational provider, or Update with patch: false (wholesale replace).")
            : this.Update(document, jsonTypeInfo, cancellationToken);

    /// <summary>
    /// Inserts the document, or if it already exists, updates it. When <paramref name="patchIfUpdate"/> is
    /// <c>true</c> (the default behaviour of <see cref="Upsert{T}(T, JsonTypeInfo{T}, CancellationToken)"/>)
    /// the existing document is RFC 7396 deep-merged; when <c>false</c> the existing body is replaced
    /// wholesale. Insert-when-absent is identical either way. Must have a non-default Id.
    /// </summary>
    /// <remarks>Wholesale replace-on-update (<paramref name="patchIfUpdate"/> = false) is implemented by the
    /// relational providers; other stores throw <see cref="NotSupportedException"/> for it. The merge default
    /// (patchIfUpdate = true) works everywhere.</remarks>
    Task Upsert<T>(T patch, bool patchIfUpdate, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
        => patchIfUpdate
            ? this.Upsert(patch, jsonTypeInfo, cancellationToken)
            : throw new NotSupportedException("Upsert(patchIfUpdate: false) — wholesale replace on update — is not supported by this provider. Use a relational provider, or Upsert with patchIfUpdate: true (RFC 7396 merge).");

    /// <summary>
    /// Updates a single property on an existing document using json_set.
    /// </summary>
    /// <param name="id">The document ID (Guid, int, long, or string). Throws <see cref="ArgumentException"/> for unsupported types.</param>
    /// <param name="property">Expression selecting the property to set.</param>
    /// <param name="value">The new value.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    /// <returns>True if a document was updated, false if not found.</returns>
    Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Removes a single property from an existing document using json_remove.
    /// </summary>
    /// <param name="id">The document ID (Guid, int, long, or string). Throws <see cref="ArgumentException"/> for unsupported types.</param>
    /// <param name="property">Expression selecting the property to remove.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    /// <returns>True if a document was updated, false if not found.</returns>
    Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Gets a document by ID.
    /// </summary>
    /// <param name="id">The document ID (Guid, int, long, or string). Throws <see cref="ArgumentException"/> for unsupported types.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Compares a modified object against the stored document with the same ID and returns
    /// a <see cref="JsonPatchDocument{T}"/> describing the differences (RFC 6902).
    /// Returns <c>null</c> if no document with the specified ID exists.
    /// </summary>
    /// <param name="id">The document ID (Guid, int, long, or string).</param>
    /// <param name="modified">The modified object to compare against the stored document.</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Queries documents using a SQL WHERE clause fragment.
    /// </summary>
    /// <param name="whereClause">SQL WHERE clause, e.g. provider-specific JSON extract syntax</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    /// <param name="parameters">Anonymous object or dictionary of parameter values.</param>
    Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Streams documents matching a SQL WHERE clause fragment one-at-a-time.
    /// </summary>
    /// <param name="whereClause">SQL WHERE clause, e.g. provider-specific JSON extract syntax</param>
    /// <param name="jsonTypeInfo">Optional type metadata for AOT-safe serialization. When null, resolved from <see cref="DocumentStoreOptions.JsonSerializerOptions"/> or via reflection.</param>
    /// <param name="parameters">Anonymous object or dictionary of parameter values.</param>
    IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Counts documents of the specified type, with an optional WHERE filter.
    /// </summary>
    Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Removes a document by ID.
    /// </summary>
    /// <param name="id">The document ID (Guid, int, long, or string). Throws <see cref="ArgumentException"/> for unsupported types.</param>
    /// <returns>True if a document was deleted.</returns>
    Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Removes all documents of the specified type.
    /// </summary>
    /// <returns>The number of documents deleted.</returns>
    Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Upserts multiple documents (RFC 7396 JSON Merge Patch) as a single batch. Every patch must have a
    /// non-default Id. The shipped providers apply the batch atomically — a multi-row statement
    /// (SQLite/DuckDB) or bulk write (MongoDB/Cosmos) where supported, otherwise a per-document loop in
    /// one transaction. For versioned types the batch is all-or-nothing: the first version conflict
    /// throws <see cref="ConcurrencyException"/> and the whole batch is rolled back.
    /// </summary>
    /// <returns>The number of documents upserted.</returns>
    /// <remarks>The default interface implementation loops <see cref="Upsert"/> without a shared
    /// transaction; every shipped store overrides it.</remarks>
    async Task<int> BatchUpsert<T>(IEnumerable<T> patches, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        var count = 0;
        foreach (var patch in patches)
        {
            await this.Upsert(patch, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            count++;
        }
        return count;
    }

    /// <summary>
    /// Updates multiple existing documents (full-document replace) as a single batch. Every document must
    /// have a non-default Id and must already exist; a missing document throws
    /// <see cref="InvalidOperationException"/> and rolls the whole batch back. For versioned types the
    /// first version conflict throws <see cref="ConcurrencyException"/> (all-or-nothing).
    /// </summary>
    /// <returns>The number of documents updated.</returns>
    /// <remarks>The default interface implementation loops <see cref="Update"/> without a shared
    /// transaction; every shipped store overrides it.</remarks>
    async Task<int> BatchUpdate<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class
    {
        var count = 0;
        foreach (var document in documents)
        {
            await this.Update(document, jsonTypeInfo, cancellationToken).ConfigureAwait(false);
            count++;
        }
        return count;
    }

    /// <summary>
    /// Removes multiple documents by Id as a single batch. The shipped providers apply the batch
    /// atomically — a single delete-by-id-list statement (relational) or bulk delete (MongoDB/Cosmos)
    /// where eligible, otherwise a per-id loop in one transaction. Ids that do not exist are ignored.
    /// </summary>
    /// <param name="ids">The document Ids (Guid, int, long, or string).</param>
    /// <returns>The number of documents actually deleted.</returns>
    /// <remarks>The default interface implementation loops <see cref="Remove"/> without a shared
    /// transaction; every shipped store overrides it.</remarks>
    async Task<int> BatchRemove<T>(IEnumerable<object> ids, CancellationToken cancellationToken = default) where T : class
    {
        var count = 0;
        foreach (var id in ids)
        {
            if (await this.Remove<T>(id, cancellationToken).ConfigureAwait(false))
                count++;
        }
        return count;
    }

    /// <summary>
    /// Opens a scope-less <see cref="IDocumentSession"/> unit of work over this store — buffer writes with
    /// Add/AddRange/Update/Upsert/Remove and commit them atomically with <see cref="IDocumentSession.SaveChanges"/>.
    /// For DI-scoped interceptor flow use <see cref="IDocumentSessionFactory"/> (which owns a child scope) or a
    /// scoped <c>IDocumentSession</c> registration instead. Dispose the session (<c>await using</c>).
    /// </summary>
    IDocumentSession OpenSession() => new DocumentSession(this, null, null);

    /// <summary>Opens a session bound to a caller-supplied DI scope (interceptors resolve their scoped services
    /// from it). The session does NOT dispose the supplied scope.</summary>
    IDocumentSession OpenSession(IServiceProvider scope) => new DocumentSession(this, scope, null);

    /// <summary>
    /// Suppresses every interceptor (per-document and bulk) for the duration of the returned scope, on the
    /// current async flow. Use it to wrap a re-entrant side-effect write made through
    /// <see cref="DocumentWriteContext.Store"/> from inside an interceptor (e.g. an outbox insert) so it does
    /// not recurse back into the interceptor pipeline. Bounded by the caller's async flow — dispose it before
    /// the hook returns.
    /// </summary>
    IDisposable SuppressInterceptors() => DocumentOperationScope.SuppressInterceptors();

    /// <summary>
    /// True when a unit of work over this store is all-or-nothing — every write buffered into one
    /// <see cref="IDocumentSession.SaveChanges"/> (or performed inside one interceptor's transaction) either
    /// lands together or not at all.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Features that must write a side effect atomically with the write that caused it — the transactional
    /// outbox is the whole reason this exists — gate on it, so a store that cannot make the promise fails at
    /// startup instead of silently degrading to a dual write.
    /// </para>
    /// <para>
    /// Only the relational providers and LiteDB report true — they run a unit of work inside a real database
    /// transaction. Every other shipped store implements a unit with the <b>compensating</b> pattern (tracked
    /// inserts are deleted when a later write in the unit throws), which undoes a failed unit but does nothing
    /// for a process that dies mid-unit — precisely the dual-write window this flag exists to rule out. Cosmos
    /// DB is a further no: "same transaction" there means "same logical partition", and the store partitions by
    /// type name. Point those backends at <see cref="IChangeFeedDocumentStore"/> instead.
    /// </para>
    /// </remarks>
    bool SupportsTransactions => false;

    /// <summary>
    /// Returns true when a locking read (<c>session.Get(id, LockMode.Update)</c> inside a transaction)
    /// takes a <b>real row lock</b> on this backend — the engine emits <c>FOR UPDATE</c> /
    /// <c>UPDLOCK, HOLDLOCK</c>, so a second locker blocks until the first transaction commits.
    /// </summary>
    /// <remarks>
    /// False does not mean <see cref="LockMode"/> is rejected — SQLite and DuckDB satisfy it through the
    /// transaction boundary (an explicit write transaction locks the whole database) — it means the store
    /// cannot serialize <i>row-level</i> contention while other rows stay writable. Anything that reserves
    /// values from a shared row (counters, sequences, leases) needs this to be true to be correct under
    /// concurrency, which is why it is a capability rather than an implementation detail.
    /// </remarks>
    bool SupportsPessimisticLocking => false;

    /// <summary>
    /// Returns true if this store supports spatial queries.
    /// </summary>
    bool SupportsSpatial => false;

    /// <summary>
    /// Queries documents within a radius (meters) of a center point, ordered by distance ascending.
    /// </summary>
    /// <param name="center">The center point to search from.</param>
    /// <param name="radiusMeters">Maximum distance in meters.</param>
    /// <param name="filter">Optional additional predicate filter.</param>
    Task<IReadOnlyList<SpatialResult<T>>> WithinRadius<T>(
        GeoPoint center,
        double radiusMeters,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>
    /// Queries documents within a geographic bounding box.
    /// </summary>
    /// <param name="box">The bounding box to search within.</param>
    /// <param name="filter">Optional additional predicate filter.</param>
    Task<IReadOnlyList<T>> WithinBoundingBox<T>(
        GeoBoundingBox box,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>
    /// Returns the nearest documents to a center point, ordered by distance ascending.
    /// </summary>
    /// <param name="center">The center point to search from.</param>
    /// <param name="count">Maximum number of results to return.</param>
    /// <param name="filter">Optional additional predicate filter.</param>
    Task<IReadOnlyList<SpatialResult<T>>> NearestNeighbors<T>(
        GeoPoint center,
        int count,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    // ── Full-geometry topological predicates ──────────────────────────────
    // Each reads "stored-geometry &lt;predicate&gt; query-geometry". When orderByDistanceFrom is supplied,
    // results are ordered by ascending distance from it and SpatialResult.DistanceMeters is populated;
    // otherwise DistanceMeters is 0 and order is unspecified. Requires MapSpatialProperty at startup.

    /// <summary>Documents whose geometry intersects <paramref name="geometry"/>.</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoIntersects<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry is contained by <paramref name="container"/> (OGC within).</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoContainedBy<T>(Geometry container, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry contains <paramref name="geometry"/>.</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoContains<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry is disjoint from <paramref name="geometry"/>. Not index-accelerated (O(n)).</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoDisjoint<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry touches <paramref name="geometry"/> (boundaries meet, interiors do not).</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoTouches<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry crosses <paramref name="geometry"/>.</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoCrosses<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry overlaps <paramref name="geometry"/> (same dimension, partial overlap).</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoOverlaps<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry equals <paramref name="geometry"/>.</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoEquals<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry covers <paramref name="geometry"/> (boundary-inclusive contains).</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoCovers<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry is covered by <paramref name="geometry"/>.</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoCoveredBy<T>(Geometry geometry, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>Documents whose geometry lies within <paramref name="meters"/> of <paramref name="geometry"/>.</summary>
    Task<IReadOnlyList<SpatialResult<T>>> GeoWithinDistance<T>(Geometry geometry, double meters, Geometry? orderByDistanceFrom = null, Expression<Func<T, bool>>? filter = null, CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Spatial queries are not supported by this provider.");

    /// <summary>
    /// Returns true if this store supports ANN vector search.
    /// </summary>
    bool SupportsVector => false;

    /// <summary>
    /// Returns the documents whose mapped embedding is nearest to <paramref name="query"/>,
    /// ordered by score ascending for distance metrics (Cosine/Euclidean) and descending for
    /// similarity metrics (DotProduct). Requires <c>MapVectorProperty&lt;T&gt;</c> at startup.
    /// </summary>
    /// <param name="query">The query embedding.</param>
    /// <param name="k">Maximum number of results to return.</param>
    /// <param name="filter">
    /// Optional predicate. Where supported (Cosmos, pgvector, SQL Server, Atlas, DuckDB) it is
    /// applied as a pre-filter inside the ANN search. SQLite post-filters after the candidate
    /// scan; see the design doc for the candidate-multiplier heuristic.
    /// </param>
    Task<IReadOnlyList<VectorResult<T>>> NearestVectors<T>(
        ReadOnlyMemory<float> query,
        int k,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Vector queries are not supported by this provider.");

    /// <summary>
    /// Returns true if this store supports full-text search.
    /// </summary>
    bool SupportsFullText => false;

    /// <summary>
    /// Runs a relevance-ranked full-text search over the property/properties registered with
    /// <c>MapFullTextProperty&lt;T&gt;</c>, returning up to <paramref name="maxResults"/> documents
    /// ordered by relevance descending. <paramref name="searchText"/> is a natural-language query
    /// (terms are OR-combined); the exact operator grammar is provider-specific.
    /// </summary>
    /// <param name="searchText">The text to search for.</param>
    /// <param name="maxResults">Maximum number of results to return, ordered by score descending.</param>
    /// <param name="filter">
    /// Optional predicate applied as a pre-filter alongside the full-text match (e.g. tenant/category
    /// scoping). Pushed into the query where the provider supports it.
    /// </param>
    Task<IReadOnlyList<FullTextResult<T>>> FullTextSearch<T>(
        string searchText,
        int maxResults = 50,
        Expression<Func<T, bool>>? filter = null,
        CancellationToken cancellationToken = default) where T : class
        => throw new NotSupportedException("Full-text queries are not supported by this provider.");

    /// <summary>
    /// Largest single <see cref="DocumentBlob"/> payload this store accepts, in bytes. <c>0</c> means blobs
    /// are not supported. Pre-flight a payload against this rather than letting the provider surface an
    /// opaque size error.
    /// </summary>
    long MaxBlobSize => 0;
}
