using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Shiny.Data.Sync;

namespace Shiny.DocumentDb.AppDataSync;


/// <summary>
/// The inbound half of the integration. Implements <see cref="IDataSyncDelegate"/> and applies each
/// pulled item back into the document store: Create/Update become an <c>Upsert</c> (or a full replace),
/// Delete becomes a <c>Remove</c>. All applies run through a unit of work committed with
/// <c>SaveChanges(suppressInterceptors: true)</c>, so no interceptor (including the write forwarder)
/// fires on mirrored data — the loop guard.
/// <para>
/// Wraps the app-supplied <see cref="IDataSyncDelegate"/>(s) — <c>SyncDocumentStore</c> takes them out of the
/// container so Shiny.Data.Sync sees only this one — so apps still observe every event exactly once and can
/// resolve their own conflicts when merge-patch is not enabled.
/// </para>
/// </summary>
public sealed class DocumentStoreSyncDelegate(
    IDocumentStore store,
    SyncDocumentRegistry registry,
    ILogger<DocumentStoreSyncDelegate> logger,
    IReadOnlyList<IDataSyncDelegate>? inner = null
) : IDataSyncDelegate
{
    readonly IReadOnlyList<IDataSyncDelegate> inner = inner ?? [];


    public async Task OnReceived(SyncReceivedItem item)
    {
        ArgumentNullException.ThrowIfNull(item);

        var registration = registry.Get(item.EntityType);
        if (registration != null)
            await this.Apply(registration, item).ConfigureAwait(false);

        foreach (var d in this.inner)
            await d.OnReceived(item).ConfigureAwait(false);
    }


    async Task Apply(SyncDocumentRegistration registration, SyncReceivedItem item)
    {
        await using var uow = store.OpenSession();

        if (item.Verb == SyncVerb.Delete)
        {
            // A server delete (a tombstone in particular) arrives with no entity at all — only the identifier.
            var entity = item.Entity ?? BuildDeleteEntity(registration, item.EntityIdentifier);
            if (entity == null)
            {
                logger.LogWarning(
                    "Inbound delete for '{Type}' carried neither an entity nor a usable identifier ('{Id}'); skipping store apply.",
                    item.EntityType.FullName, item.EntityIdentifier
                );
                return;
            }
            registration.BufferRemove(uow, entity);
        }
        else if (item.Entity == null)
        {
            logger.LogWarning(
                "Inbound {Verb} for '{Type}' had no deserialized entity; skipping store apply.",
                item.Verb, item.EntityType.FullName
            );
            return;
        }
        else if (registration.InboundMode == InboundApplyMode.Update)
        {
            await registration.BufferReplace(uow, item.Entity, CancellationToken.None).ConfigureAwait(false);
        }
        else
        {
            registration.BufferUpsert(uow, item.Entity);
        }

        // Suppressed: no interceptor runs, so this apply does NOT echo back to the outbox.
        await uow.SaveChanges(suppressInterceptors: true).ConfigureAwait(false);
    }


    static ISyncEntity? BuildDeleteEntity(SyncDocumentRegistration registration, string? identifier)
        => string.IsNullOrEmpty(identifier) ? null : registration.BuildDeleteEntity(identifier);


    public async Task OnSent(SyncOperation operation, string? responseBody)
    {
        foreach (var d in this.inner)
            await d.OnSent(operation, responseBody).ConfigureAwait(false);
    }


    public async Task OnError(SyncOperation operation, int statusCode, Exception ex)
    {
        foreach (var d in this.inner)
            await d.OnError(operation, statusCode, ex).ConfigureAwait(false);
    }


    public async Task<ConflictResolution> OnConflict(SyncOperation operation, string remotePayload)
    {
        var registration = FindByEndpointKey(operation.EndpointKey);
        if (registration is { UseMergePatchConflicts: true } && operation.Payload != null)
            return ConflictResolution.UseMerged(MergeLocalChanges(remotePayload, operation.Payload));

        // Same contract Shiny.Data.Sync applies across delegates: the first answer wins; one that throws is
        // skipped.
        foreach (var d in this.inner)
        {
            try
            {
                return await d.OnConflict(operation, remotePayload).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "App delegate OnConflict threw for '{Key}'; trying the next one.", operation.EndpointKey);
            }
        }

        // No app delegate and no merge resolver — fall back to accepting the server state.
        return ConflictResolution.AcceptRemote;
    }


    SyncDocumentRegistration? FindByEndpointKey(string endpointKey)
        // Sync's endpoint key defaults to the entity type's FullName.
        => registry.All.FirstOrDefault(r => r.DocumentType.FullName == endpointKey);


    /// <summary>
    /// Field-level merge of the local pending document onto the remote one.
    /// <para>
    /// Shiny.Data.Sync hands the resolver only the two current states — the queued local payload and the
    /// server's — never the version both sides started from, so a true three-way diff is not possible. The
    /// local changes are therefore taken to be the local fields that <i>differ</i> from the remote, with two
    /// rules that keep a serialized entity from clobbering the server:
    /// </para>
    /// <list type="bullet">
    /// <item>a <c>null</c> (or absent) local value is "not set", never "delete" — a serialized entity carries a
    /// null for every unset member, so treating it as a removal would wipe remote data;</item>
    /// <item>nested objects merge member by member, so an untouched sub-object keeps the server's members.</item>
    /// </list>
    /// A field changed on both sides to different non-null values resolves to the local value; a field cleared
    /// locally keeps the remote value. Use an app <c>OnConflict</c> when either needs to go the other way.
    /// </summary>
    internal static string MergeLocalChanges(string remoteJson, string localJson)
    {
        var remote = JsonNode.Parse(remoteJson);
        var local = JsonNode.Parse(localJson);
        var result = Merge(remote, local);
        return result?.ToJsonString() ?? "null";
    }


    static JsonNode? Merge(JsonNode? remote, JsonNode? local)
    {
        if (local is null)
            return remote?.DeepClone();

        if (local is not JsonObject localObj || remote is not JsonObject remoteObj)
            return local.DeepClone();

        var result = (JsonObject)remoteObj.DeepClone();
        var changed = localObj.Where(kvp => kvp.Value is not null && !JsonNode.DeepEquals(kvp.Value, remoteObj[kvp.Key]));

        foreach (var (key, value) in changed)
        {
            var remoteValue = result.TryGetPropertyValue(key, out var existing) ? existing : null;
            result[key] = Merge(remoteValue, value);
        }
        return result;
    }
}
