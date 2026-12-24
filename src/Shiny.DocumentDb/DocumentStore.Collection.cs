using System.Collections.Concurrent;
using System.Data.Common;
using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb;

public partial class DocumentStore
{
    /// <summary>Telemetry for the JSON-collection surface — the same tracker every other operation uses.</summary>
    internal Diagnostics.OperationTracker Tracker => this.tracker;

    readonly ConcurrentDictionary<(string Name, string IdProperty), IJsonDocumentCollection> namedCollections = new();
    readonly ConcurrentDictionary<Type, IJsonDocumentCollection> typedCollections = new();

    /// <inheritdoc />
    public IJsonDocumentCollection Collection(string name, string idProperty = "id")
    {
        // The only place a collection name is minted, so it is the choke point where the name is validated
        // before it can reach a WHERE literal or an index identifier.
        DynamicNames.ValidateCollection(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(idProperty);
        return this.namedCollections.GetOrAdd((name, idProperty),
            key => new JsonDocumentCollection(this, this.BuildTarget(key.Name, key.IdProperty)));
    }

    /// <inheritdoc />
    public IJsonDocumentCollection Collection(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return this.typedCollections.GetOrAdd(type, t => new JsonDocumentCollection(this, this.BuildTarget(t)));
    }

    // ── Shared delete cores ─────────────────────────────────────────────
    // Type-free at the SQL layer; the sidecar and history helpers take the (nullable) document type, so a
    // schema-free collection simply has none to purge.

    /// <summary>
    /// Deletes one row and everything hanging off it. <paramref name="afterWrite"/> runs inside the same
    /// session as the delete, before it returns, so a transactional after-hook still sees the write.
    /// </summary>
    internal Task<bool> RemoveRowCoreAsync(
        JsonLaneTarget target,
        string resolvedId,
        Action<DbCommand>? appendFilters,
        Func<Task>? afterWrite,
        CancellationToken ct)
        => this.ExecuteWriteAsync(target.TableName, target.DocumentType, async session =>
        {
            var removed = await this.RemoveRowAsync(session, target, resolvedId, appendFilters, ct).ConfigureAwait(false);
            if (removed && afterWrite != null)
                await afterWrite().ConfigureAwait(false);
            return removed;
        }, ct);

    // The delete itself plus its sidecar rows and history tombstone, on the caller's session.
    async Task<bool> RemoveRowAsync(DocumentStoreSession session, JsonLaneTarget target, string resolvedId, Action<DbCommand>? appendFilters, CancellationToken ct)
    {
        int rows;
        await using (var cmd = session.CreateCommand())
        {
            var sql = $"DELETE FROM {Qt(target.TableName)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", target.TypeName);
            this.AddTenantParam(cmd);
            appendFilters?.Invoke(cmd);

            this.Log(cmd.CommandText);
            rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (rows > 0 && target.DocumentType is { } documentType)
        {
            await this.DeleteSidecarsAsync(session, documentType, target.TableName, target.TypeName, resolvedId, ct).ConfigureAwait(false);
            await this.AppendHistoryAsync(session, documentType, target.TableName, resolvedId, target.TypeName, TemporalOperation.Removed, null, ct).ConfigureAwait(false);
        }
        return rows > 0;
    }

    /// <summary>
    /// A collection's single delete. A type-keyed collection rides the same pipeline as <c>Remove&lt;T&gt;</c>: its
    /// global query filters narrow the delete and its interceptors run (a cancelling one — soft delete — replaces
    /// the delete). Both are resolved by CLR type, so a schema-free collection has neither.
    /// </summary>
    internal async Task<bool> RemoveJsonCoreAsync(JsonLaneTarget target, string resolvedId, CancellationToken ct)
    {
        var ctx = this.NewJsonWriteContext(DocumentOperation.Delete, target, null, resolvedId);
        if (!await this.RunBeforeWriteAsync(ctx, ct).ConfigureAwait(false))
            return ctx!.CancelResult;

        return await this.RemoveRowCoreAsync(
            target,
            resolvedId,
            cmd => this.AppendGlobalFilters(cmd, target),
            () => this.RunAfterWriteAsync(ctx, resolvedId, null, ct),
            ct).ConfigureAwait(false);
    }

    internal async Task<int> BatchRemoveCoreAsync(JsonLaneTarget target, IReadOnlyList<string> resolvedIds, CancellationToken ct)
    {
        // Interceptors run outside the store's connection (a soft-delete interceptor writes back through ctx.Store),
        // so with any active they remove one document at a time through the single-delete pipeline.
        if (target.DocumentType != null && this.RequiresImplicitUnit())
        {
            var removed = 0;
            foreach (var id in resolvedIds)
                removed += await this.RemoveJsonCoreAsync(target, id, ct).ConfigureAwait(false) ? 1 : 0;
            return removed;
        }

        return await this.ExecuteAsync(target.TableName, async session =>
        {
            await using var transaction = await session.Connection.BeginTransactionAsync(ct).ConfigureAwait(false);
            try
            {
                var txSession = new DocumentStoreSession(session.Connection, transaction);
                int n;
                if (this.IsJsonBatchDeleteFastEligible(target))
                {
                    n = await BatchDeleteByIdsCoreAsync(
                        target.TableName, target.TypeName, resolvedIds, txSession.CreateCommand, this.provider, this.logging, ct).ConfigureAwait(false);
                }
                else
                {
                    // A tenant, global query filters, sidecar rows or history make the id-list delete unsafe: it would
                    // reach other tenants' rows and leave sidecars and history behind. Delete per id instead.
                    n = 0;
                    foreach (var id in resolvedIds)
                        n += await this.RemoveRowAsync(txSession, target, id, cmd => this.AppendGlobalFilters(cmd, target), ct).ConfigureAwait(false) ? 1 : 0;
                }
                await transaction.CommitAsync(ct).ConfigureAwait(false);
                return n;
            }
            catch
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }, ct).ConfigureAwait(false);
    }

    bool IsJsonBatchDeleteFastEligible(JsonLaneTarget target)
        => this.tenantIdAccessor == null
            && (target.DocumentType is not { } type
                || (!this.HasSidecars(type)
                    && this.options.ResolveTemporalMapping(type) == null
                    && this.options.ResolveQueryFilters(type).Count == 0));

    internal async Task<int> ClearCoreAsync(JsonLaneTarget target, CancellationToken ct)
    {
        // Set-based interceptors (soft delete turns a Clear into a flag update) run before the store's connection is
        // taken, as for Clear<T>; a schema-free collection has no type for them to match.
        var bulkCtx = target.DocumentType is { } bulkType
            ? this.options.Interceptors.NewBulk(bulkType, DocumentOperation.Clear, target.TypeName)
            : null;
        if (bulkCtx != null)
            bulkCtx.Store = this;
        if (!await this.RunBeforeBulkAsync(bulkCtx, ct).ConfigureAwait(false))
            return bulkCtx!.CancelAffected;

        var deleted = await this.ExecuteAsync(target.TableName, async session =>
        {
            var hasFilters = target.DocumentType is { } filteredType && this.options.ResolveQueryFilters(filteredType).Count > 0;

            // A tenant- or filter-scoped clear can't use the by-type sidecar clears: they would drop rows of documents
            // the clear leaves in place.
            if ((this.tenantIdAccessor != null || hasFilters) && target.DocumentType is { } scopedType && this.HasSidecars(scopedType))
            {
                return await this.DeleteWithSidecarsAsync(session, scopedType, target.TableName, target.TypeName, cmd =>
                {
                    AddParameter(cmd, "@typeName", target.TypeName);
                    this.AddTenantParam(cmd);
                    var predicate = "TypeName = @typeName" + GetTenantFilter();
                    return this.BindGlobalFilters(cmd, target) is { } filter ? $"{predicate} AND ({filter})" : predicate;
                }, ct).ConfigureAwait(false);
            }

            await using var cmd = session.CreateCommand();
            var sql = $"DELETE FROM {Qt(target.TableName)} WHERE TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", target.TypeName);
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, target);

            this.Log(cmd.CommandText);
            var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            if (rows > 0 && target.DocumentType is { } documentType)
                await this.ClearSidecarsAsync(session, documentType, target.TableName, target.TypeName, ct).ConfigureAwait(false);
            return rows;
        }, ct).ConfigureAwait(false);

        await this.RunAfterBulkAsync(bulkCtx, deleted, ct).ConfigureAwait(false);
        return deleted;
    }

    internal Task CreateJsonIndexCoreAsync(JsonLaneTarget target, IReadOnlyList<string> jsonPaths, CancellationToken ct)
    {
        var indexName = IndexExpressionHelper.BuildIndexName(target.TypeName, jsonPaths);
        return this.ExecuteAsync(target.TableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            cmd.CommandText = this.provider.BuildCreateJsonIndexSql(indexName, target.TableName, jsonPaths, target.TypeName);
            this.Log(cmd.CommandText);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }, ct);
    }

    /// <summary>Builds a query bound to <paramref name="target"/> rather than to a CLR type.</summary>
    internal Internal.DocumentQuery<System.Text.Json.Nodes.JsonObject> BuildCollectionQuery(JsonLaneTarget target)
        => new(
            this,
            jsonTypeInfo: null,
            target.TypeName,
            target.TableName,
            target.TypeInfo,
            static json => System.Text.Json.Nodes.JsonNode.Parse(json)!.AsObject(),
            doc => target.Ids.ReadStorageId(doc));
}
