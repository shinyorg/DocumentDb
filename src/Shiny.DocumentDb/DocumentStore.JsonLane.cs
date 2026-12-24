using System.Collections.Concurrent;
using System.Data.Common;
using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;

namespace Shiny.DocumentDb;

public partial class DocumentStore
{
    // Update = full replace (update-only); UpdateMerge = RFC 7396 merge (update-only);
    // Upsert = merge-or-insert; UpsertReplace = replace-or-insert.
    internal enum JsonWriteKind { Insert, Update, Upsert, UpdateMerge, UpsertReplace }

    readonly ConcurrentDictionary<Type, JsonLaneIdAccessor> jsonIdAccessors = new();

    // ── Target construction ─────────────────────────────────────────────
    // One record replaces the `Type` parameter that used to thread through this whole file. A CLR type fills
    // in every field; a collection name fills in the first three and leaves the rest null.

    readonly ConcurrentDictionary<(string Name, string IdProperty), JsonLaneTarget> dynamicTargets = new();

    internal JsonLaneTarget BuildTarget(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return new JsonLaneTarget(
            this.ResolveTypeName(type),
            this.ResolveTableName(type),
            () => this.GetJsonIdAccessor(type),
            type,
            this.TryGetTypeInfo(type),
            this.options.ResolveVersionMapping(type),
            this.options.ResolveSpatialMapping(type),
            this.options.ResolveVectorMapping(type));
    }

    internal JsonLaneTarget BuildTarget(string name, string idProperty)
    {
        DynamicNames.ValidateCollection(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(idProperty);
        return this.dynamicTargets.GetOrAdd((name, idProperty), key => new JsonLaneTarget(
            key.Name,
            this.options.ResolveTableName(key.Name),
            () => new DynamicIdBinding(key.IdProperty),
            DocumentType: null,
            TypeInfo: null,
            Version: null,
            Spatial: null,
            Vector: null));
    }

    // Best-effort: a type whose JsonTypeInfo cannot be resolved (no context registered, reflection disabled)
    // still works for writes — only the path-resolving query surface needs it, and that reports its own error.
    JsonTypeInfo? TryGetTypeInfo(Type type)
    {
        try { return this.jsonOptions.GetTypeInfo(type); }
        catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException) { return null; }
    }

    // ── Reads ───────────────────────────────────────────────────────────

    internal Task<JsonNode?> GetJsonImpl(JsonLaneTarget target, object id, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(id);
        var resolvedId = target.Ids.ResolveId(id);
        return this.ExecuteAsync(target.TableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT Data FROM {Qt(target.TableName)} WHERE Id = @id AND TypeName = @typeName";
            sql += GetTenantFilter() ?? "";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@id", resolvedId);
            AddParameter(cmd, "@typeName", target.TypeName);
            this.AddTenantParam(cmd);
            this.AppendGlobalFilters(cmd, target);

            this.Log(cmd.CommandText);
            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return result is string json ? JsonNode.Parse(json) : null;
        }, cancellationToken);
    }

    internal Task<IReadOnlyList<JsonNode>> QueryJsonImpl(JsonLaneTarget target, string whereClause, object? parameters, CancellationToken cancellationToken)
    {
        return this.ExecuteAsync(target.TableName, async session =>
        {
            await using var cmd = session.CreateCommand();
            var sql = $"SELECT Data FROM {Qt(target.TableName)} WHERE TypeName = @typeName{GetTenantFilter() ?? ""} AND ({whereClause})";
            cmd.CommandText = sql + ";";
            AddParameter(cmd, "@typeName", target.TypeName);
            this.AddTenantParam(cmd);
            BindParameters(cmd, parameters);
            this.AppendGlobalFilters(cmd, target);

            this.Log(cmd.CommandText);
            return await ReadListAsync(cmd, json => (JsonNode)JsonNode.Parse(json)!, cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    internal IAsyncEnumerable<JsonNode> QueryStreamJsonImpl(JsonLaneTarget target, string whereClause, object? parameters, CancellationToken cancellationToken)
    {
        return this.ReadStreamAsync(
            target.TableName,
            cmd =>
            {
                var sql = $"SELECT Data FROM {Qt(target.TableName)} WHERE TypeName = @typeName{GetTenantFilter() ?? ""} AND ({whereClause})";
                cmd.CommandText = sql + ";";
                AddParameter(cmd, "@typeName", target.TypeName);
                this.AddTenantParam(cmd);
                BindParameters(cmd, parameters);
                this.AppendGlobalFilters(cmd, target);
            },
            json => (JsonNode)JsonNode.Parse(json)!,
            cancellationToken);
    }

    // ── Write dispatch ──────────────────────────────────────────────────

    /// <summary>Writes one document and returns its id, or null when an interceptor cancelled the write.</summary>
    internal async Task<string?> WriteOneAsync(JsonLaneTarget target, JsonObject document, JsonWriteKind kind, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(document);

        // The node is written in place: a generated Id (and bumped version) is injected onto the
        // caller's object, mirroring the typed Insert<T>/Update<T> contract.
        string? publishedId = null;
        await this.ExecuteAsync(target.TableName, async session =>
        {
            var written = await this.WriteOneJsonAsync(session, target, document, kind, ct).ConfigureAwait(false);
            publishedId = written?.Id;
            return 0;
        }, ct).ConfigureAwait(false);

        if (publishedId != null)
            this.PublishJsonChange(target, kind, publishedId, document);
        return publishedId;
    }

    /// <summary>Writes many documents in one transaction and returns how many were written.</summary>
    internal async Task<int> WriteManyAsync(JsonLaneTarget target, IReadOnlyList<JsonObject> elements, JsonWriteKind kind, CancellationToken ct)
    {
        if (elements.Count == 0)
            return 0;

        var written = new List<(string Id, JsonObject Obj)>(elements.Count);
        await this.ExecuteAsync(target.TableName, async session =>
        {
            await using var transaction = await session.Connection.BeginTransactionAsync(ct).ConfigureAwait(false);
            try
            {
                var txSession = new DocumentStoreSession(session.Connection, transaction);
                foreach (var obj in elements)
                {
                    var result = await this.WriteOneJsonAsync(txSession, target, obj, kind, ct).ConfigureAwait(false);
                    if (result != null)
                        written.Add((result.Value.Id, obj));
                }
                await transaction.CommitAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                throw;
            }
            return 0;
        }, ct).ConfigureAwait(false);

        foreach (var (id, obj) in written)
            this.PublishJsonChange(target, kind, id, obj);
        return written.Count;
    }

    /// <summary>Dispatches a <see cref="JsonObject"/> (one) or <see cref="JsonArray"/> (many, atomic).</summary>
    internal async Task<int> WriteJsonAsync(JsonLaneTarget target, JsonNode document, JsonWriteKind kind, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(document);

        if (document is JsonObject singleObj)
            return await this.WriteOneAsync(target, singleObj, kind, ct).ConfigureAwait(false) == null ? 0 : 1;

        if (document is JsonArray array)
        {
            var elements = new List<JsonObject>(array.Count);
            foreach (var element in array)
            {
                if (element is not JsonObject o)
                    throw new ArgumentException(
                        "Every element of a JsonArray passed to the JSON write lane must be a JsonObject.");
                elements.Add(o);
            }
            return await this.WriteManyAsync(target, elements, kind, ct).ConfigureAwait(false);
        }

        throw new ArgumentException(
            $"{kind} requires a JsonObject (one document) or JsonArray (many). Received a {document.GetType().Name}.");
    }

    // Null when an interceptor cancelled this document's write (nothing written, nothing published, not counted).
    async Task<(string Id, int? Version)?> WriteOneJsonAsync(
        DocumentStoreSession session, JsonLaneTarget target, JsonObject obj, JsonWriteKind kind, CancellationToken ct)
    {
        var typeName = target.TypeName;
        var tableName = target.TableName;
        var idAccessor = target.Ids;
        var versionMapping = target.Version;
        var spatialMapping = target.Spatial;
        var vectorMapping = target.Vector;

        // Mode predicates: update-only (no insert) vs upsert (insert-when-absent), and merge vs replace.
        var isUpdateMode = kind is JsonWriteKind.Update or JsonWriteKind.UpdateMerge;
        var isUpsertMode = kind is JsonWriteKind.Upsert or JsonWriteKind.UpsertReplace;
        var isMerge = kind is JsonWriteKind.Upsert or JsonWriteKind.UpdateMerge;

        var op = kind switch
        {
            JsonWriteKind.Insert => DocumentOperation.Insert,
            _ when isUpdateMode => DocumentOperation.Update,
            _ => DocumentOperation.Upsert
        };
        // Interceptors fire with Document == null (no CLR instance); GetJson()/GetJsonDocument() expose the
        // supplied body. Object-mutating interceptors are a no-op on this lane.
        var ctx = this.NewJsonWriteContext(op, target, obj.ToJsonString(this.jsonOptions));
        if (!await this.RunBeforeWriteAsync(ctx, ct).ConfigureAwait(false))
            return null;

        var isDefaultId = idAccessor.IsDefaultId(obj);

        // Mapped-property presence: Insert/Update always; Upsert only when there is no Id (guaranteed insert).
        if (!isUpsertMode || isDefaultId)
            ValidateMappedPresence(obj, typeName, spatialMapping, vectorMapping);

        string id;
        if (isDefaultId)
        {
            if (isUpdateMode)
                throw new InvalidOperationException(
                    $"Update requires a non-default Id on the '{typeName}' document.");

            // Schema-free generates locally (UUIDv7); a declared id defers to the store's sequence path, or
            // refuses outright when it is a string.
            id = idAccessor.TryGenerateId(typeName)
                 ?? await this.GenerateIdAsync(session, idAccessor.Kind, tableName, typeName, ct).ConfigureAwait(false);
            idAccessor.WriteId(obj, id);
        }
        else
        {
            id = idAccessor.ReadStorageId(obj)!;
        }

        int? expectedVersion = null;
        int? newVersion = null;
        if (versionMapping != null)
        {
            var member = versionMapping.JsonPath;
            switch (kind)
            {
                case JsonWriteKind.Insert:
                    JsonLaneNodes.WriteVersion(obj, member, 1);
                    newVersion = 1;
                    break;

                case JsonWriteKind.Update:
                    var expected = JsonLaneNodes.ReadVersion(obj, member);
                    JsonLaneNodes.WriteVersion(obj, member, expected + 1);
                    expectedVersion = expected;
                    newVersion = expected + 1;
                    break;

                case JsonWriteKind.UpdateMerge:
                    // A partial merge that carries a version (> 0) does optimistic concurrency: CAS on it and
                    // bump. A partial JsonObject with no version leaves the key absent — don't CAS, and don't
                    // write a version into the patch (that would clobber the stored value through the merge).
                    var expectedMerge = JsonLaneNodes.ReadVersion(obj, member);
                    if (expectedMerge > 0)
                    {
                        JsonLaneNodes.WriteVersion(obj, member, expectedMerge + 1);
                        expectedVersion = expectedMerge;
                        newVersion = expectedMerge + 1;
                    }
                    break;

                case JsonWriteKind.Upsert or JsonWriteKind.UpsertReplace:
                    var current = JsonLaneNodes.ReadVersion(obj, member);
                    newVersion = current > 0 ? current + 1 : 1;
                    JsonLaneNodes.WriteVersion(obj, member, newVersion.Value);
                    expectedVersion = current > 0 ? current : null;
                    break;
            }
        }

        var json = obj.ToJsonString(this.jsonOptions);
        // A typed collection over a DocumentMetadata type keeps the envelope as the only copy, exactly like the typed
        // lane — a metadata member in the incoming JSON is dropped rather than written into the body.
        if (target.DocumentType != null)
            json = MetadataSupport.StripFromBody(json, MetadataSupport.For(target.DocumentType, target.TypeInfo, this.jsonOptions));
        // Same rule as the typed lane: on a merge an empty embedding means "not supplied", so it must not
        // overwrite the stored vector while the index write (which reads it the same way) leaves the row alone.
        if (isMerge)
            json = JsonMergePatch.StripUnsetVector(json, vectorMapping?.JsonPath);

        switch (kind)
        {
            case JsonWriteKind.Insert:
                await this.InsertCoreAsync(session, tableName, id, typeName, json, ct).ConfigureAwait(false);
                break;

            case JsonWriteKind.Update:
                await this.UpdateCoreAsync(session, tableName, id, typeName, json, expectedVersion, versionMapping?.JsonPath, cmd => this.AppendGlobalFilters(cmd, target), ct).ConfigureAwait(false);
                break;

            case JsonWriteKind.Upsert:
                await this.UpsertMergeCoreAsync(session, tableName, id, typeName, json, expectedVersion, versionMapping?.JsonPath, ct).ConfigureAwait(false);
                break;

            case JsonWriteKind.UpdateMerge:
                await this.MergeOrReplaceCoreAsync(session, tableName, id, typeName, json, expectedVersion, versionMapping?.JsonPath, merge: true, insertIfMissing: false, ct).ConfigureAwait(false);
                break;

            case JsonWriteKind.UpsertReplace:
                await this.MergeOrReplaceCoreAsync(session, tableName, id, typeName, json, expectedVersion, versionMapping?.JsonPath, merge: false, insertIfMissing: true, ct).ConfigureAwait(false);
                break;
        }

        // A merge only carries the members it changes (and nulls are stripped before it reaches the row), so an
        // absent location/embedding must leave the sidecar alone. The whole-document kinds are authoritative:
        // there a JSON null is the documented "no value", so the stale row goes.
        await this.SpatialUpsertFromNodeAsync(session, target.DocumentType, tableName, id, typeName, spatialMapping, obj, pruneWhenAbsent: !isMerge, ct).ConfigureAwait(false);
        await this.VectorUpsertFromNodeAsync(session, target.DocumentType, tableName, typeName, id, vectorMapping, obj, pruneWhenAbsent: !isMerge, ct).ConfigureAwait(false);

        // History is resolved by CLR type, so a schema-free collection records none.
        if (target.DocumentType != null)
        {
            var temporalOp = kind == JsonWriteKind.Insert ? TemporalOperation.Inserted : TemporalOperation.Updated;
            // Merge modes change the row in place; pass null so history reads back the post-merge document.
            var providedJson = isMerge ? null : json;
            await this.AppendHistoryAsync(session, target.DocumentType, tableName, id, typeName, temporalOp, providedJson, ct).ConfigureAwait(false);
        }

        await this.RunAfterWriteAsync(ctx, id, newVersion, ct).ConfigureAwait(false);
        return (id, newVersion);
    }

    static void ValidateMappedPresence(JsonObject obj, string typeName, SpatialMapping? spatial, VectorMapping? vector)
    {
        List<string>? missing = null;
        if (spatial != null && JsonLaneNodes.IsMemberMissing(obj, spatial.JsonPath))
            (missing ??= new()).Add(spatial.JsonPath);
        if (vector != null && JsonLaneNodes.IsMemberMissing(obj, vector.JsonPath))
            (missing ??= new()).Add(vector.JsonPath);

        if (missing == null)
            return;

        var noun = missing.Count == 1 ? "property" : "properties";
        throw new InvalidOperationException(
            $"Document of type '{typeName}' is missing mapped {noun}: {string.Join(", ", missing)}. " +
            "The JSON write lane stores the body AS-IS, so every mapped property must be present " +
            "(use JSON null to indicate no value).");
    }

    async Task SpatialUpsertFromNodeAsync(DocumentStoreSession session, Type? documentType, string tableName, string id, string typeName, SpatialMapping? mapping, JsonObject obj, bool pruneWhenAbsent, CancellationToken ct)
    {
        if (mapping == null)
            return;
        var sql = this.provider.BuildSpatialUpsertSql(tableName);
        if (sql == null)
            return;

        obj.TryGetPropertyValue(mapping.JsonPath, out var member);
        var geometry = member is null ? null : Internal.Spatial.SpatialJson.FromNode(member);
        if (geometry is null)
        {
            // JSON null / missing → "no location". On a whole-document write that clears the index row; on a
            // merge the member simply wasn't in the patch, so the stored location and its row stay.
            if (pruneWhenAbsent && documentType != null)
                await this.SpatialDeleteAsync(session, documentType, tableName, id, typeName, ct).ConfigureAwait(false);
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

    async Task VectorUpsertFromNodeAsync(DocumentStoreSession session, Type? documentType, string tableName, string typeName, string id, VectorMapping? mapping, JsonObject obj, bool pruneWhenAbsent, CancellationToken ct)
    {
        if (!this.provider.SupportsVector || mapping == null)
            return;

        obj.TryGetPropertyValue(mapping.JsonPath, out var member);
        var vec = JsonLaneNodes.ReadVector(member, mapping.JsonPath);
        if (vec.Length == 0)
        {
            // JSON null / empty → no embedding, mirroring the typed empty-embedding rule. Prune only when the
            // write carried the whole document.
            if (pruneWhenAbsent && documentType != null)
                await this.VectorDeleteAsync(session, documentType, tableName, typeName, id, ct).ConfigureAwait(false);
            return;
        }

        if (vec.Length != mapping.Dimensions)
            throw new ArgumentException(
                $"Vector for document '{id}' of type '{typeName}' has {vec.Length} elements; expected {mapping.Dimensions}.");

        var sql = this.provider.BuildVectorUpsertSql(tableName, typeName, mapping);
        if (sql == null)
            return;

        await using var cmd = session.CreateCommand();
        cmd.CommandText = sql;
        AddParameter(cmd, "@vecDocId", id);
        AddParameter(cmd, "@vecTypeName", typeName);
        AddParameter(cmd, "@embedding", this.provider.FormatVectorParameter(vec, mapping));
        this.Log(cmd.CommandText);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    // The change broadcaster's subjects are keyed by CLR type, so a schema-free write has no subject to
    // publish to. A name-keyed subject dictionary is a small, separate piece of work.
    void PublishJsonChange(JsonLaneTarget target, JsonWriteKind kind, string id, JsonObject obj)
    {
        if (target.DocumentType == null)
            return;

        var changeType = kind == JsonWriteKind.Insert ? DocumentChangeType.Inserted : DocumentChangeType.Updated;
        this.broadcaster.Publish(target.DocumentType, changeType, id, obj.ToJsonString(this.jsonOptions), this.jsonOptions);
    }

    // ── Non-generic helpers ─────────────────────────────────────────────

    string ResolveTypeName(Type type) => TypeNameResolver.Resolve(type, this.options.TypeNameResolution);

    string ResolveTableName(Type type) => this.options.ResolveTableName(this.ResolveTypeName(type));

    JsonLaneIdAccessor GetJsonIdAccessor(Type type)
        => this.jsonIdAccessors.GetOrAdd(type, t =>
            JsonLaneIdAccessor.Create(t, this.options.ResolveIdPropertyName(t) ?? "Id", this.jsonOptions));

    // DocumentWriteContext.DocumentType is non-nullable, so a schema-free write runs no per-document
    // interceptors. Making it nullable is a public breaking change that deserves its own release note.
    DocumentWriteContext? NewJsonWriteContext(DocumentOperation op, JsonLaneTarget target, string? rawJson, object? id = null)
    {
        if (target.DocumentType == null)
            return null;

        var typeName = target.TypeName;
        var type = target.DocumentType;
        var pipeline = this.options.Interceptors;
        if (!pipeline.HasPerDoc || DocumentOperationScope.Suppressed)
            return null;

        var (scope, interceptors) = pipeline.ResolveWrite(DocumentOperationScope.CurrentServices);
        if (interceptors.Count == 0)
            return null;

        return new DocumentWriteContext
        {
            Operation = op,
            Source = DocumentOperationScope.Current,
            DocumentType = type,
            TypeName = typeName,
            Id = id,
            Document = null,
            RawJson = rawJson,
            // On the late-bound JSON lane ctx.Store is the top-level store (committed-state / best-effort tier —
            // this lane is not routed through the implicit one-op unit), and ctx.Services is the ambient scope.
            Store = this,
            Services = scope,
            Interceptors = interceptors
        };
    }

    // Global query filters are Expression<Func<T,bool>> keyed by CLR type — there is no T to build one for a
    // schema-free collection, so the concept does not apply rather than being unimplemented.
    void AppendGlobalFilters(DbCommand cmd, JsonLaneTarget target)
    {
        var clause = this.BindGlobalFilters(cmd, target);
        if (clause == null)
            return;

        var sql = cmd.CommandText.TrimEnd();
        var hasTrailingSemicolon = sql.EndsWith(';');
        if (hasTrailingSemicolon)
            sql = sql.Substring(0, sql.Length - 1).TrimEnd();
        cmd.CommandText = sql + $" AND ({clause})" + (hasTrailingSemicolon ? ";" : "");
    }

    /// <summary>
    /// Translates a type-keyed collection's global query filters into a WHERE fragment and binds its parameters onto
    /// <paramref name="cmd"/>; null for a schema-free collection or a type without filters.
    /// </summary>
    string? BindGlobalFilters(DbCommand cmd, JsonLaneTarget target)
    {
        if (target.DocumentType is not { } type)
            return null;

        var filters = this.options.ResolveQueryFilters(type);
        if (filters.Count == 0)
            return null;

        JsonTypeInfo info;
        try
        {
            info = this.jsonOptions.GetTypeInfo(type);
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException(
                $"Global query filters for '{type.Name}' require a resolvable JsonTypeInfo. " +
                "Configure a JsonSerializerContext via DocumentStoreOptions.JsonSerializerOptions, or register the type.", ex);
        }

        var parameter = filters[0].Predicate.Parameters[0];
        Expression body = filters[0].Predicate.Body;
        for (var i = 1; i < filters.Count; i++)
        {
            var next = filters[i].Predicate;
            var replaced = new JsonLaneParameterReplacer(next.Parameters[0], parameter).Visit(next.Body);
            body = Expression.AndAlso(body, replaced);
        }

        var node = ExpressionLowerer.Lower(body, this.jsonOptions, info);
        var (clause, parms) = SqlPredicateEmitter.Emit(node, this.provider);
        foreach (var kv in parms)
            AddParameter(cmd, kv.Key, kv.Value);
        return clause;
    }
}

sealed class JsonLaneParameterReplacer(ParameterExpression from, ParameterExpression to) : ExpressionVisitor
{
    protected override Expression VisitParameter(ParameterExpression node)
        => node == from ? to : base.VisitParameter(node);
}
