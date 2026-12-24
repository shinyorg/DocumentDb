using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using Shiny.Data.Sync;
using Shiny;

namespace Shiny.DocumentDb.AppDataSync;


/// <summary>
/// One synced document type's wiring. Holds the per-type options plus typed delegates captured at
/// <see cref="ISyncDocumentBuilder.Sync{T}"/> time (where the type is concrete and known to implement
/// <see cref="ISyncEntity"/>), so the stateless forwarder / inbound delegate can act on the type
/// without runtime generic construction on the hot path.
/// </summary>
public sealed class SyncDocumentRegistration
{
    public required Type DocumentType { get; init; }
    public required SyncWriteKinds OutboundKinds { get; init; }
    public required InboundApplyMode InboundMode { get; init; }
    public required bool UseMergePatchConflicts { get; init; }

    /// <summary>Calls <c>IDataSyncManager.Queue&lt;T&gt;(verb, (T)entity)</c> typed.</summary>
    public required Func<IDataSyncManager, SyncVerb, object, Task> Queue { get; init; }

    /// <summary>Buffers an Upsert of <c>(T)entity</c> into the supplied unit of work.</summary>
    public required Action<IDocumentSession, object> BufferUpsert { get; init; }

    /// <summary>
    /// Buffers a full-document replace of <c>(T)entity</c> into the supplied unit of work: an <c>Update</c> when
    /// the document is already stored, an <c>Add</c> when it is not (a pulled Create — or an Update for a record
    /// this device has never seen — has nothing to update yet).
    /// </summary>
    public required Func<IDocumentSession, object, CancellationToken, Task> BufferReplace { get; init; }

    /// <summary>Buffers a Remove of an entity (reading its strongly-typed id) into the unit of work.</summary>
    public required Action<IDocumentSession, object> BufferRemove { get; init; }

    /// <summary>
    /// Builds an entity instance carrying just the given identifier, so a delete-by-id write can be
    /// queued (<c>Queue&lt;T&gt;</c> reads <see cref="ISyncEntity.Identifier"/>). Returns null when the
    /// identifier can't be applied to the type's id property.
    /// </summary>
    public required Func<string, ISyncEntity?> BuildDeleteEntity { get; init; }

    /// <summary>Creates a probe instance for serializer-equivalence validation, or null if unavailable.</summary>
    public required Func<object?> CreateProbe { get; init; }

    /// <summary>Serializes a probe through Shiny.Data.Sync's <c>Json.Default</c> serializer.</summary>
    public required Func<object, string> SerializeViaSync { get; init; }

    /// <summary>Serializes a probe through the supplied DocumentDb <see cref="JsonSerializerOptions"/>.</summary>
    public required Func<object, JsonSerializerOptions, string> SerializeViaStore { get; init; }


    /// <summary>Builds the typed wiring for <typeparamref name="T"/> from its declared options.</summary>
    [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "The serializer-equivalence probe path is annotated with DynamicallyAccessedMembers on T and only runs at startup validation; types are user-constructed.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "The serializer-equivalence probe path is annotated with DynamicallyAccessedMembers on T and only runs at startup validation; types are user-constructed.")]
    internal static SyncDocumentRegistration Create<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T>(
        SyncDocumentOptions<T> options
    ) where T : class, ISyncEntity
    {
        var idGetter = SyncDeleteEntityFactory.CreateIdGetter<T>();

        return new SyncDocumentRegistration
        {
            DocumentType = typeof(T),
            OutboundKinds = options.OutboundKinds,
            InboundMode = options.InboundMode,
            UseMergePatchConflicts = options.UseMergePatchConflicts,
            Queue = static (manager, verb, entity) => manager.Queue(verb, (T)entity),
            BufferUpsert = static (uow, entity) => uow.Upsert((T)entity),
            BufferReplace = async (uow, entity, ct) =>
            {
                var id = idGetter(entity);
                var existing = id is null ? null : await uow.Get<T>(id, cancellationToken: ct).ConfigureAwait(false);
                if (existing is null)
                    uow.Add((T)entity);
                else
                    uow.Update((T)entity);
            },
            BufferRemove = (uow, entity) =>
            {
                var id = idGetter(entity);
                if (id != null)
                    uow.Remove<T>(id);
            },
            BuildDeleteEntity = SyncDeleteEntityFactory.Create<T>(),
            CreateProbe = static () =>
            {
                try { return Activator.CreateInstance<T>(); }
                catch { return null; }
            },
            SerializeViaSync = static probe => Shiny.Json.Default.Serialize((T)probe),
            SerializeViaStore = static (probe, jsonOptions) => JsonSerializer.Serialize((T)probe, jsonOptions)
        };
    }
}


/// <summary>
/// The set of document types wired for sync. Registered as a singleton; consumed by the write
/// forwarder and the inbound delegate.
/// </summary>
public sealed class SyncDocumentRegistry
{
    readonly Dictionary<Type, SyncDocumentRegistration> byType = new();

    internal void Add(SyncDocumentRegistration registration)
    {
        if (!this.byType.TryAdd(registration.DocumentType, registration))
            throw new InvalidOperationException(
                $"Document type '{registration.DocumentType.FullName}' is already registered for sync."
            );
    }

    public bool IsSynced(Type documentType) => this.byType.ContainsKey(documentType);

    public SyncDocumentRegistration? Get(Type documentType)
        => this.byType.TryGetValue(documentType, out var r) ? r : null;

    public IReadOnlyCollection<SyncDocumentRegistration> All => this.byType.Values;
}
