namespace Shiny.DocumentDb.AppDataSync;


/// <summary>Which local write operations are forwarded to the Shiny.Data.Sync outbox.</summary>
[Flags]
public enum SyncWriteKinds
{
    None = 0,
    Insert = 1,
    Update = 2,
    Delete = 4,
    All = Insert | Update | Delete
}


/// <summary>How inbound (pulled) items are applied to the local document store.</summary>
public enum InboundApplyMode
{
    /// <summary>Apply Create/Update via <c>Upsert</c> (RFC 7396 merge). Default.</summary>
    Upsert,

    /// <summary>Apply Create/Update via <c>Update</c> (full-document replace).</summary>
    Update
}


/// <summary>Per-type sync configuration declared via <see cref="ISyncDocumentBuilder.Sync{T}"/>.</summary>
public sealed class SyncDocumentOptions<T> where T : class
{
    /// <summary>Which local write operations are forwarded to <c>Queue</c> (default: all).</summary>
    public SyncWriteKinds OutboundKinds { get; set; } = SyncWriteKinds.All;

    /// <summary>Apply inbound items into the store with Upsert (merge) vs Update (replace). Default Upsert.</summary>
    public InboundApplyMode InboundMode { get; set; } = InboundApplyMode.Upsert;

    /// <summary>
    /// Opt into the field-level merge conflict resolver for this type. When enabled the supplied sync
    /// delegate answers <c>ConflictResolution.UseMerged(...)</c> instead of delegating to the app's
    /// <c>OnConflict</c>: the server document, overlaid with the local fields that differ from it. Shiny.Data.Sync
    /// does not carry the common base version, so a field changed on both sides resolves to the local value,
    /// and a <c>null</c>/absent local value never clears a server value (a serialized entity carries nulls for
    /// every unset member). Nested objects merge member by member.
    /// </summary>
    public bool UseMergePatchConflicts { get; set; }
}
