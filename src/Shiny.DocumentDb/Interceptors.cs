using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;

namespace Shiny.DocumentDb;

/// <summary>The kind of write operation an interceptor is observing.</summary>
public enum DocumentOperation
{
    Insert,
    Update,
    Upsert,
    Delete,
    Clear
}

/// <summary>Where a write originated — a direct API call, or an internal temporal-driven write (e.g. Restore).</summary>
public enum DocumentOperationSource
{
    Direct,
    Temporal
}

/// <summary>
/// Intercepts single-document writes (<c>Insert</c>, <c>BatchInsert</c> per item, <c>Update</c>, <c>Upsert</c>,
/// <c>Remove</c>). The after-hook runs inside the same transaction as the write, after it succeeds and before
/// commit, so it sees the generated id/version and can perform transactional side effects (e.g. an outbox).
/// Per-document interceptors do NOT fire for set-based operations — see <see cref="IDocumentBulkInterceptor"/>.
/// </summary>
public interface IDocumentInterceptor
{
    /// <summary>
    /// Fires before the document is serialized and written. Mutations to <see cref="DocumentWriteContext.Document"/>
    /// are persisted. Call <see cref="DocumentWriteContext.Cancel"/> to replace the write with your own (the store
    /// performs no write, no <see cref="AfterWrite"/> runs, and no change notification is published). Throw to abort
    /// the write (and roll back the surrounding unit).
    /// </summary>
    Task BeforeWrite(DocumentWriteContext ctx, CancellationToken ct);

    /// <summary>Fires after the write succeeds, inside the transaction, with id/version populated.</summary>
    Task AfterWrite(DocumentWriteContext ctx, CancellationToken ct);

    /// <summary>
    /// Relative execution order. Lower runs first. Interceptors with equal <see cref="Order"/> keep their
    /// registration order (options-registered before DI-registered). Defaults to <c>0</c>.
    /// </summary>
    int Order => 0;
}

/// <summary>Context passed to an <see cref="IDocumentInterceptor"/>.</summary>
public sealed class DocumentWriteContext
{
    public DocumentOperation Operation { get; init; }
    public DocumentOperationSource Source { get; init; }
    public required Type DocumentType { get; init; }
    public required string TypeName { get; init; }

    /// <summary>
    /// The DI scope for this write. The caller's ambient scope (flowed from the <see cref="IDocumentSession"/>
    /// driving the write — a scoped session, a factory session, or the pipeline's fallback child scope), never
    /// null (the empty provider when nothing is registered). Resolve scoped services here, never in the
    /// interceptor's constructor (interceptors may be singletons).
    /// </summary>
    public IServiceProvider Services { get; internal set; } = Internal.EmptyServiceProvider.Instance;

    /// <summary>
    /// The originating, operation-scoped store. Inside a unit of work (and for a single write, which runs as an
    /// implicit one-operation unit) this is the transaction-bound store, so reads and side-effect writes made
    /// through it — or through <see cref="Session"/> — run on the same connection and transaction as the triggering
    /// write (an <c>AfterWrite</c> outbox insert commits atomically and sees this unit's uncommitted rows).
    /// Never null. Valid only within the hook — do not capture it past <c>AfterWrite</c>.
    /// </summary>
    public IDocumentStore Store { get; internal set; } = null!;

    IDocumentSession? session;

    /// <summary>
    /// A unit-of-work <see cref="IDocumentSession"/> bound to this write's transaction — the natural handle for
    /// re-entrant side effects. <c>ctx.Session.Add(outbox); await ctx.Session.SaveChanges();</c> flushes into the
    /// current transaction (no separate commit) and sees its uncommitted rows. Wrap in
    /// <see cref="IDocumentSession.SuppressInterceptors"/> to avoid recursing into interceptors.
    /// </summary>
    public IDocumentSession Session => this.session ??= DocumentSession.ForTransaction(this.Store, this.Services);

    /// <summary>The document id. May be a default/unassigned value in <see cref="IDocumentInterceptor.BeforeWrite"/> for auto-generated ids; populated by <see cref="IDocumentInterceptor.AfterWrite"/>.</summary>
    public object? Id { get; internal set; }

    object? document;
    string? cachedJson;

    /// <summary>The document. Mutable in <see cref="IDocumentInterceptor.BeforeWrite"/>. Null for delete-by-id.
    /// Assigning a new value invalidates any JSON cached by <see cref="GetJson"/>.</summary>
    public object? Document
    {
        get => this.document;
        set
        {
            this.document = value;
            this.cachedJson = null;
        }
    }

    /// <summary>Serialize delegate the store supplies when it builds the context (it holds the
    /// <c>JsonTypeInfo</c>/options; the pipeline does not). Null for deletes / when no document is present.</summary>
    internal Func<object, string>? JsonFactory { get; set; }

    /// <summary>Pre-materialized JSON for the late-bound JSON write lane, where there is no CLR
    /// <see cref="Document"/> to serialize. When set, <see cref="GetJson"/> returns it directly.</summary>
    internal string? RawJson { get; set; }

    /// <summary>
    /// The exact JSON that will be persisted for <see cref="Document"/>, serialized with the store's
    /// configured options/typeInfo. Computed on first access and cached; the cache is invalidated if an
    /// earlier interceptor replaces <see cref="Document"/>. Returns null for deletes (no document).
    /// </summary>
    public string? GetJson()
    {
        if (this.RawJson != null)
            return this.RawJson;
        if (this.document == null || this.JsonFactory == null)
            return null;
        return this.cachedJson ??= this.JsonFactory(this.document);
    }

    /// <summary>Parsed form of <see cref="GetJson"/>. Caller owns the returned document — dispose it (<c>using</c>).</summary>
    public JsonDocument? GetJsonDocument()
    {
        var json = this.GetJson();
        return json == null ? null : JsonDocument.Parse(json);
    }

    /// <summary>The optimistic-concurrency version, when the type maps one.</summary>
    public int? Version { get; internal set; }

    /// <summary>True once an interceptor has called <see cref="Cancel"/> for this write.</summary>
    public bool Cancelled { get; private set; }

    /// <summary>The outcome a cancelled write reports to its caller — see <see cref="Cancel"/>.</summary>
    public bool CancelResult { get; private set; } = true;

    // Guards Cancel() to the BeforeWrite phase; the pipeline flips it around the BeforeWrite loop.
    internal bool CancelAllowed { get; set; }

    /// <summary>
    /// Replaces the store's write with whatever this interceptor did itself (typically through
    /// <see cref="Session"/> or <see cref="Store"/>) — the classic case being soft delete, where a
    /// <see cref="DocumentOperation.Delete"/> becomes an update. The store performs no write for this operation,
    /// no later interceptor's <c>BeforeWrite</c> runs, no <c>AfterWrite</c> fires, and no change notification or
    /// temporal history entry is written (the write you performed produces its own). Valid only inside
    /// <see cref="IDocumentInterceptor.BeforeWrite"/> — throws elsewhere. To fail a write instead of replacing
    /// it, throw.
    /// </summary>
    /// <param name="succeeded">What the caller sees: <c>Remove</c> returns this value. Pass <c>false</c> when your
    /// replacement write matched nothing. Ignored where the operation reports no result — typed
    /// <c>Insert</c>/<c>Update</c>/<c>Upsert</c> return no value, and the late-bound JSON lane simply omits the
    /// cancelled document from its returned count.</param>
    public void Cancel(bool succeeded = true)
    {
        if (!this.CancelAllowed)
            throw new InvalidOperationException("Cancel() is only valid inside IDocumentInterceptor.BeforeWrite.");
        this.Cancelled = true;
        this.CancelResult = succeeded;
    }

    // After-write only:
    public bool Succeeded { get; internal set; }
    public Exception? Error { get; internal set; }

    /// <summary>
    /// Registers work that must happen only once this write is durable — publishing to a message bus, pushing to a
    /// sync queue, calling another system — as opposed to work that must be atomic with it (write that through
    /// <see cref="Session"/> or <see cref="Store"/> instead).
    /// <list type="bullet">
    /// <item>Inside a transaction — a unit of work, a session's <c>SaveChanges</c>, an explicit
    /// <see cref="IDocumentSession.BeginTransaction(CancellationToken)"/>, or a single relational write (which runs
    /// as an implicit one-operation unit) — the callback is queued and runs after the <b>outermost</b> transaction
    /// commits, before the committing call returns. It is discarded if the transaction rolls back.</item>
    /// <item>Where no transaction is pending (stores and lanes that commit each write as it happens, such as the
    /// late-bound JSON collection lane) it runs immediately, inline in the <c>AfterWrite</c> call, and the returned
    /// task completes when it has. There the write may still hold the store's connection, so such a callback must
    /// not call back into the same store (on a single-connection provider like SQLite that waits forever).</item>
    /// </list>
    /// Callbacks run in registration order, once each. The data is already committed when they run, so an exception
    /// from one surfaces from the committing call (<c>SaveChanges</c>, <c>Commit</c>, the write itself) and skips the
    /// callbacks after it; handle failures inside the callback when that matters.
    /// </summary>
    public Task OnCommitted(Func<CancellationToken, Task> callback, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(callback);
        if (this.CommitSink == null)
            return callback(cancellationToken);

        this.CommitSink.AddCommitCallback(callback);
        return Task.CompletedTask;
    }

    // The pending transaction OnCommitted defers to; null when the write commits as it happens.
    internal ICommitCallbackSink? CommitSink { get; set; }

    // The effective interceptor list for this write, resolved (scope-aware) once when the context is built.
    internal IReadOnlyList<IDocumentInterceptor> Interceptors { get; set; } = [];
}

/// <summary>A pending transaction that runs <see cref="DocumentWriteContext.OnCommitted"/> callbacks after it
/// commits and drops them if it rolls back.</summary>
interface ICommitCallbackSink
{
    void AddCommitCallback(Func<CancellationToken, Task> callback);

    /// <summary>Runs (and clears) the queued callbacks — called by the owner once the transaction has committed.</summary>
    Task RunCommitCallbacksAsync(CancellationToken cancellationToken);
}

/// <summary>
/// Intercepts set-based writes (<c>ExecuteUpdate</c>, <c>ExecuteDelete</c>, <c>Clear</c>) that never materialize the
/// affected documents. Fires once per call with the translated predicate and affected count.
/// </summary>
public interface IDocumentBulkInterceptor
{
    /// <summary>Fires once before the set-based write. Call <see cref="DocumentBulkContext.Cancel"/> to replace it
    /// with your own set-based write. Throw to abort.</summary>
    Task BeforeBulkWrite(DocumentBulkContext ctx, CancellationToken ct);

    /// <summary>Fires once after the set-based write, with <see cref="DocumentBulkContext.AffectedCount"/> populated.</summary>
    Task AfterBulkWrite(DocumentBulkContext ctx, CancellationToken ct);

    /// <summary>
    /// Relative execution order. Lower runs first. Interceptors with equal <see cref="Order"/> keep their
    /// registration order (options-registered before DI-registered). Defaults to <c>0</c>.
    /// </summary>
    int Order => 0;
}

/// <summary>Context passed to an <see cref="IDocumentBulkInterceptor"/>.</summary>
public sealed class DocumentBulkContext
{
    public DocumentOperation Operation { get; init; }
    public DocumentOperationSource Source { get; init; }
    public required Type DocumentType { get; init; }
    public required string TypeName { get; init; }

    /// <summary>The DI scope for this set-based write (see <see cref="DocumentWriteContext.Services"/>). Never null.</summary>
    public IServiceProvider Services { get; internal set; } = Internal.EmptyServiceProvider.Instance;

    /// <summary>
    /// The originating, operation-scoped store (see <see cref="DocumentWriteContext.Store"/>). Populated for the
    /// store-driven set-based operations (<c>Clear</c>) — where it is the only handle a cancelling interceptor has,
    /// since there is no source query — and null on the query-driven ones, which expose <see cref="QueryAs{T}"/>
    /// instead.
    /// </summary>
    public IDocumentStore Store { get; internal set; } = null!;

    IDocumentSession? session;

    /// <summary>A unit-of-work session bound to this write's transaction (see <see cref="DocumentWriteContext.Session"/>).
    /// Available only where <see cref="Store"/> is populated.</summary>
    public IDocumentSession Session => this.session ??= DocumentSession.ForTransaction(
        this.Store ?? throw new InvalidOperationException("ctx.Session is not available for this set-based operation."), this.Services);

    /// <summary>The translated WHERE clause (including injected query filters); null for Clear-all.</summary>
    public string? WhereClause { get; init; }

    /// <summary>
    /// For <c>ExecuteUpdate</c>: the property/value assignments in the order they were declared — one entry for
    /// the single-property overload, several for the builder overload. Empty for <c>Delete</c>/<c>Clear</c>.
    /// </summary>
    public IReadOnlyList<(string Property, object? Value)> Assignments { get; init; } = [];

    /// <summary>Number of documents affected — populated in <see cref="IDocumentBulkInterceptor.AfterBulkWrite"/>.</summary>
    public int AffectedCount { get; internal set; }

    // The originating IDocumentQuery<T>; type-erased because this context is not generic.
    internal object? SourceQuery { get; set; }

    /// <summary>
    /// The query this set-based write came from, so a cancelling interceptor can re-issue it differently —
    /// e.g. <c>ctx.QueryAs&lt;T&gt;()!.ExecuteUpdate(x =&gt; x.IsDeleted, true)</c> in place of an
    /// <c>ExecuteDelete</c>. The same predicate (and any injected query filters) still apply. Null for
    /// <see cref="DocumentOperation.Clear"/>, which has no source query, and when <typeparamref name="T"/>
    /// does not match <see cref="DocumentType"/>.
    /// </summary>
    public IDocumentQuery<T>? QueryAs<T>() where T : class => this.SourceQuery as IDocumentQuery<T>;

    /// <summary>True once an interceptor has called <see cref="Cancel"/> for this write.</summary>
    public bool Cancelled { get; private set; }

    /// <summary>The affected count a cancelled set-based write reports to its caller.</summary>
    public int CancelAffected { get; private set; }

    // Guards Cancel() to the BeforeBulkWrite phase; the pipeline flips it around the BeforeBulk loop.
    internal bool CancelAllowed { get; set; }

    /// <summary>
    /// Replaces the store's set-based write with whatever this interceptor did itself — e.g. turning an
    /// <c>ExecuteDelete</c> into an <c>ExecuteUpdate</c> via <see cref="QueryAs{T}"/>. The store performs no
    /// write, no later interceptor's <c>BeforeBulkWrite</c> runs, no <c>AfterBulkWrite</c> fires, and no change
    /// notification is published. Valid only inside <see cref="IDocumentBulkInterceptor.BeforeBulkWrite"/> —
    /// throws elsewhere.
    /// </summary>
    /// <param name="affected">The count the caller sees returned from <c>ExecuteDelete</c> /
    /// <c>ExecuteUpdate</c> / <c>Clear</c> — pass the count your replacement write reported.</param>
    public void Cancel(int affected = 0)
    {
        if (!this.CancelAllowed)
            throw new InvalidOperationException("Cancel() is only valid inside IDocumentBulkInterceptor.BeforeBulkWrite.");
        this.Cancelled = true;
        this.CancelAffected = affected;
    }

    // The effective bulk-interceptor list for this write, resolved (scope-aware) once when the context is built.
    internal IReadOnlyList<IDocumentBulkInterceptor> Interceptors { get; set; } = [];
}

/// <summary>
/// Shared interceptor storage, registration, and execution. The core and each document-provider options
/// class holds one of these, so the public registration API (`AddInterceptor` / `OnBeforeWrite&lt;T&gt;` …)
/// AND the per-write execution helpers are identical everywhere without duplication. Returns null contexts
/// (no allocation) when nothing is registered, keeping the no-interceptor hot path free.
/// </summary>
public sealed class InterceptorPipeline
{
    readonly List<IDocumentInterceptor> perDoc = new();
    readonly List<IDocumentBulkInterceptor> bulk = new();

    // The container root, captured once. DI-registered interceptors are resolved FRESH from the flowing
    // (session / fallback) scope per write — so a scoped interceptor resolves the caller's own instance,
    // rather than being captured once from the root (which forced the old scoped-interceptor ban).
    IServiceProvider? rootServices;
    bool hasDiPerDoc;
    bool hasDiBulk;

    // Options-registered interceptors, stable-sorted by Order. Cached; the DI ones are merged in per write.
    IReadOnlyList<IDocumentInterceptor>? sortedOptionsPerDoc;
    IReadOnlyList<IDocumentBulkInterceptor>? sortedOptionsBulk;

    bool HasAnyPerDoc => this.perDoc.Count > 0 || this.hasDiPerDoc;
    bool HasAnyBulk => this.bulk.Count > 0 || this.hasDiBulk;

    /// <summary>True when any DI-registered interceptor exists. The scope-less fallback child scope (opened by
    /// the unit-of-work engine when no ambient session scope flows) is gated on this — so scoped interceptors
    /// resolve a real scope everywhere, with no marker interface needed.</summary>
    public bool HasDiInterceptors => this.hasDiPerDoc || this.hasDiBulk;

    void InvalidateEffective()
    {
        this.sortedOptionsPerDoc = null;
        this.sortedOptionsBulk = null;
    }

    IReadOnlyList<IDocumentInterceptor> SortedOptionsPerDoc()
        => this.sortedOptionsPerDoc ??= this.perDoc.OrderBy(i => i.Order).ToList();

    IReadOnlyList<IDocumentBulkInterceptor> SortedOptionsBulk()
        => this.sortedOptionsBulk ??= this.bulk.OrderBy(i => i.Order).ToList();

    // Effective per-doc list for one write: options (registered on this pipeline) + DI (resolved from the
    // flowing scope), stable-sorted by Order. When no DI interceptors exist, returns the cached options list.
    // Null-safe resolve of the DI enumerable — works on any IServiceProvider (some are not the MS DI container,
    // which is the only one that auto-registers IEnumerable<T>). GetService(typeof(IEnumerable<T>)) returns null
    // when nothing is registered, unlike GetServices<T>() which throws on a bare provider.
    static IEnumerable<T> Resolve<T>(IServiceProvider scope)
        => scope.GetService(typeof(IEnumerable<T>)) as IEnumerable<T> ?? [];

    IReadOnlyList<IDocumentInterceptor> ResolvePerDoc(IServiceProvider scope)
    {
        if (!this.hasDiPerDoc)
            return this.SortedOptionsPerDoc();
        var merged = new List<IDocumentInterceptor>(this.perDoc);
        merged.AddRange(Resolve<IDocumentInterceptor>(scope));
        return merged.OrderBy(i => i.Order).ToList();
    }

    IReadOnlyList<IDocumentBulkInterceptor> ResolveBulk(IServiceProvider scope)
    {
        if (!this.hasDiBulk)
            return this.SortedOptionsBulk();
        var merged = new List<IDocumentBulkInterceptor>(this.bulk);
        merged.AddRange(Resolve<IDocumentBulkInterceptor>(scope));
        return merged.OrderBy(i => i.Order).ToList();
    }

    // ── Registration ────────────────────────────────────────────────────
    public void Add(IDocumentInterceptor interceptor)
    {
        ArgumentNullException.ThrowIfNull(interceptor);
        this.perDoc.Add(interceptor);
        this.InvalidateEffective();
    }

    public void AddBulk(IDocumentBulkInterceptor interceptor)
    {
        ArgumentNullException.ThrowIfNull(interceptor);
        this.bulk.Add(interceptor);
        this.InvalidateEffective();
    }

    /// <summary>
    /// Captures the container root so DI-registered interceptors can be resolved (scope-aware) per write.
    /// Idempotent — the first call wins. DI-resolved interceptors execute AFTER options-registered ones. DI
    /// presence is probed once inside a scope so a scoped registration does not trip scope validation.
    /// </summary>
    public void AttachServiceProvider(IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (this.rootServices != null)
            return;
        this.rootServices = services;

        var scopeFactory = services.GetService(typeof(IServiceScopeFactory)) as IServiceScopeFactory;
        if (scopeFactory != null)
        {
            using var probe = scopeFactory.CreateScope();
            this.hasDiPerDoc = Resolve<IDocumentInterceptor>(probe.ServiceProvider).Any();
            this.hasDiBulk = Resolve<IDocumentBulkInterceptor>(probe.ServiceProvider).Any();
        }
        else
        {
            this.hasDiPerDoc = Resolve<IDocumentInterceptor>(services).Any();
            this.hasDiBulk = Resolve<IDocumentBulkInterceptor>(services).Any();
        }
        this.InvalidateEffective();
    }

    public void AddBefore<T>(Func<DocumentWriteContext, CancellationToken, Task> handler) where T : class
    {
        ArgumentNullException.ThrowIfNull(handler);
        this.perDoc.Add(new LambdaInterceptor(typeof(T), handler, null));
        this.InvalidateEffective();
    }

    public void AddAfter<T>(Func<DocumentWriteContext, CancellationToken, Task> handler) where T : class
    {
        ArgumentNullException.ThrowIfNull(handler);
        this.perDoc.Add(new LambdaInterceptor(typeof(T), null, handler));
        this.InvalidateEffective();
    }

    // ── Per-document execution ──────────────────────────────────────────
    public bool HasPerDoc => this.HasAnyPerDoc;

    public DocumentWriteContext? NewWrite<T>(DocumentOperation op, string typeName, object? id, T? document, IDocumentStore store, IServiceProvider? services, Func<object, string>? jsonFactory = null) where T : class
    {
        if (!this.HasAnyPerDoc || DocumentOperationScope.Suppressed)
            return null;
        var scope = services ?? this.rootServices ?? Internal.EmptyServiceProvider.Instance;
        var list = this.ResolvePerDoc(scope);
        if (list.Count == 0)
            return null;
        return new DocumentWriteContext { Operation = op, Source = DocumentOperationScope.Current, DocumentType = typeof(T), TypeName = typeName, Id = id, Document = document, JsonFactory = jsonFactory, Store = store, Services = scope, Interceptors = list, CommitSink = store as ICommitCallbackSink };
    }

    // Resolves the effective scope + per-doc interceptor list for a write built OUTSIDE NewWrite (the late-bound
    // JSON lane constructs its own context). Returns an empty list when nothing applies.
    public (IServiceProvider Scope, IReadOnlyList<IDocumentInterceptor> Interceptors) ResolveWrite(IServiceProvider? services)
    {
        var scope = services ?? this.rootServices ?? Internal.EmptyServiceProvider.Instance;
        return (scope, this.ResolvePerDoc(scope));
    }

    /// <summary>Runs the before-write chain. Returns false when an interceptor called
    /// <see cref="DocumentWriteContext.Cancel"/> — the caller must then skip its write entirely (no store write,
    /// no <see cref="AfterWrite"/>, no change notification) and report
    /// <see cref="DocumentWriteContext.CancelResult"/>.</summary>
    public async Task<bool> BeforeWrite(DocumentWriteContext? ctx, CancellationToken ct)
    {
        if (ctx == null) return true;
        var list = ctx.Interceptors;
        ctx.CancelAllowed = true;
        try
        {
            for (var i = 0; i < list.Count; i++)
            {
                await list[i].BeforeWrite(ctx, ct).ConfigureAwait(false);
                if (ctx.Cancelled)
                    return false;
            }
        }
        finally
        {
            ctx.CancelAllowed = false;
        }
        return true;
    }

    public async Task AfterWrite(DocumentWriteContext? ctx, object? id, int? version, CancellationToken ct)
    {
        if (ctx == null) return;
        ctx.Id = id;
        ctx.Version = version;
        ctx.Succeeded = true;
        var list = ctx.Interceptors;
        for (var i = 0; i < list.Count; i++)
            await list[i].AfterWrite(ctx, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs per-document <c>BeforeWrite</c> over a batch before serialization, applying any document
    /// replacements back into <paramref name="documents"/>. Returns the contexts (index-aligned) to pass
    /// to <see cref="AfterWrite"/> after each row is written, or null when no interceptors are registered.
    /// </summary>
    public async Task<DocumentWriteContext[]?> BeforeWriteBatch<T>(IList<T> documents, string typeName, IDocumentStore store, IServiceProvider? services, CancellationToken ct, Func<object, string>? jsonFactory = null) where T : class
    {
        if (!this.HasAnyPerDoc || DocumentOperationScope.Suppressed) return null;
        var ctxs = new DocumentWriteContext[documents.Count];
        for (var i = 0; i < documents.Count; i++)
        {
            var ctx = this.NewWrite(DocumentOperation.Insert, typeName, null, documents[i], store, services, jsonFactory)!;
            var proceed = await this.BeforeWrite(ctx, ct).ConfigureAwait(false);
            if (!proceed)
                throw new NotSupportedException(
                    $"An interceptor cancelled item {i} of a batched insert of '{typeName}'. DocumentWriteContext.Cancel() is not supported for batch writes — the rows are written as one set, so individual rows cannot be skipped. Insert the documents one at a time, or filter them before calling BatchInsert.");
            if (ctx.Document is T replaced)
                documents[i] = replaced;
            ctxs[i] = ctx;
        }
        return ctxs;
    }

    // ── Bulk (set-based) execution ──────────────────────────────────────
    public DocumentBulkContext? NewBulk<T>(DocumentOperation op, string typeName, string? whereClause = null, IReadOnlyList<(string Property, object? Value)>? assignments = null, IDocumentQuery<T>? sourceQuery = null) where T : class
        => this.NewBulk(typeof(T), op, typeName, whereClause, assignments, sourceQuery);

    /// <summary>The late-bound form, for a write that knows its document type only at runtime (a type-keyed JSON
    /// collection).</summary>
    internal DocumentBulkContext? NewBulk(Type documentType, DocumentOperation op, string typeName, string? whereClause = null, IReadOnlyList<(string Property, object? Value)>? assignments = null, object? sourceQuery = null)
    {
        if (!this.HasAnyBulk || DocumentOperationScope.Suppressed)
            return null;
        var scope = DocumentOperationScope.CurrentServices ?? this.rootServices ?? Internal.EmptyServiceProvider.Instance;
        var list = this.ResolveBulk(scope);
        if (list.Count == 0)
            return null;
        return new DocumentBulkContext { Operation = op, Source = DocumentOperationScope.Current, DocumentType = documentType, TypeName = typeName, WhereClause = whereClause, Assignments = assignments ?? [], SourceQuery = sourceQuery, Services = scope, Interceptors = list };
    }

    /// <summary>Runs the before-bulk chain. Returns false when an interceptor called
    /// <see cref="DocumentBulkContext.Cancel"/> — the caller must then skip its write entirely and report
    /// <see cref="DocumentBulkContext.CancelAffected"/>.</summary>
    public async Task<bool> BeforeBulk(DocumentBulkContext? ctx, CancellationToken ct)
    {
        if (ctx == null) return true;
        var list = ctx.Interceptors;
        ctx.CancelAllowed = true;
        try
        {
            for (var i = 0; i < list.Count; i++)
            {
                await list[i].BeforeBulkWrite(ctx, ct).ConfigureAwait(false);
                if (ctx.Cancelled)
                    return false;
            }
        }
        finally
        {
            ctx.CancelAllowed = false;
        }
        return true;
    }

    public async Task AfterBulk(DocumentBulkContext? ctx, int affected, CancellationToken ct)
    {
        if (ctx == null) return;
        ctx.AffectedCount = affected;
        var list = ctx.Interceptors;
        for (var i = 0; i < list.Count; i++)
            await list[i].AfterBulkWrite(ctx, ct).ConfigureAwait(false);
    }
}

/// <summary>Store-level interceptor control.</summary>
public static class DocumentStoreInterceptorExtensions
{
    /// <summary>
    /// Suppresses every interceptor (per-document and set-based) for writes made on this async flow until the
    /// returned scope is disposed — the store-level twin of <see cref="IDocumentSession.SuppressInterceptors"/>.
    /// Use it to perform the raw write an interceptor would otherwise replace (e.g. a real delete on a
    /// soft-delete-mapped type). Await the writes inside the <c>using</c>: returning the task un-scoped pops the
    /// suppression before the write runs.
    /// </summary>
    public static IDisposable SuppressInterceptors(this IDocumentStore store)
    {
        ArgumentNullException.ThrowIfNull(store);
        return DocumentOperationScope.SuppressInterceptors();
    }
}

/// <summary>Adapts <c>OnBeforeWrite&lt;T&gt;</c>/<c>OnAfterWrite&lt;T&gt;</c> lambdas to <see cref="IDocumentInterceptor"/>, filtered by type.</summary>
sealed class LambdaInterceptor : IDocumentInterceptor
{
    readonly Type documentType;
    readonly Func<DocumentWriteContext, CancellationToken, Task>? before;
    readonly Func<DocumentWriteContext, CancellationToken, Task>? after;

    public LambdaInterceptor(Type documentType, Func<DocumentWriteContext, CancellationToken, Task>? before, Func<DocumentWriteContext, CancellationToken, Task>? after)
    {
        this.documentType = documentType;
        this.before = before;
        this.after = after;
    }

    public Task BeforeWrite(DocumentWriteContext ctx, CancellationToken ct)
        => this.before != null && ctx.DocumentType == this.documentType ? this.before(ctx, ct) : Task.CompletedTask;

    public Task AfterWrite(DocumentWriteContext ctx, CancellationToken ct)
        => this.after != null && ctx.DocumentType == this.documentType ? this.after(ctx, ct) : Task.CompletedTask;
}

/// <summary>
/// Ambient flag marking the current write's <see cref="DocumentOperationSource"/>. Temporal-driven writes
/// (e.g. Restore) push <see cref="DocumentOperationSource.Temporal"/> around their inner Insert/Update so
/// interceptors can tell them apart from direct calls. Defaults to <see cref="DocumentOperationSource.Direct"/>.
/// </summary>
static class DocumentOperationScope
{
    static readonly AsyncLocal<DocumentOperationSource> current = new();
    static readonly AsyncLocal<bool> suppressed = new();
    static readonly AsyncLocal<IServiceProvider?> services = new();

    public static DocumentOperationSource Current => current.Value;

    /// <summary>The ambient DI scope flowing through the current async operation, set by a scoped
    /// <see cref="DocumentContext"/> (or a pipeline fallback child scope). Null when no scope is flowing.</summary>
    public static IServiceProvider? CurrentServices => services.Value;

    /// <summary>Flows <paramref name="serviceProvider"/> as the ambient DI scope for the duration of the
    /// returned scope, restoring the previous value on dispose. Interceptors read it via
    /// <see cref="DocumentWriteContext.Services"/>.</summary>
    public static IDisposable EnterServices(IServiceProvider serviceProvider)
    {
        var previous = services.Value;
        services.Value = serviceProvider;
        return new PopServices(previous);
    }

    /// <summary>True while a <see cref="SuppressInterceptors"/> scope is active on this async flow. When set,
    /// the pipeline builds no contexts and runs no interceptors for the duration of the scope.</summary>
    public static bool Suppressed => suppressed.Value;

    public static IDisposable Push(DocumentOperationSource source)
    {
        var previous = current.Value;
        current.Value = source;
        return new Pop(previous);
    }

    /// <summary>Suppresses every interceptor (per-document and bulk) for the duration of the returned scope.
    /// Bounded by the caller's async flow — see <see cref="UnitOfWork.SaveChanges(bool, CancellationToken)"/>.</summary>
    public static IDisposable SuppressInterceptors()
    {
        var previous = suppressed.Value;
        suppressed.Value = true;
        return new PopSuppress(previous);
    }

    sealed class Pop : IDisposable
    {
        readonly DocumentOperationSource previous;
        bool done;
        public Pop(DocumentOperationSource previous) => this.previous = previous;
        public void Dispose()
        {
            if (this.done) return;
            this.done = true;
            current.Value = this.previous;
        }
    }

    sealed class PopSuppress : IDisposable
    {
        readonly bool previous;
        bool done;
        public PopSuppress(bool previous) => this.previous = previous;
        public void Dispose()
        {
            if (this.done) return;
            this.done = true;
            suppressed.Value = this.previous;
        }
    }

    sealed class PopServices : IDisposable
    {
        readonly IServiceProvider? previous;
        bool done;
        public PopServices(IServiceProvider? previous) => this.previous = previous;
        public void Dispose()
        {
            if (this.done) return;
            this.done = true;
            services.Value = this.previous;
        }
    }
}
