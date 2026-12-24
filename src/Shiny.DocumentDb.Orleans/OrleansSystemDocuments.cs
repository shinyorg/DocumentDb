using Shiny.DocumentDb.Hosting;

namespace Shiny.DocumentDb.Orleans;

/// <summary>
/// The store-side configuration every Orleans system document needs: a mapped version property, which is what
/// turns a write into a compare-and-swap. Without it a stale grain-state write, membership update or reminder
/// upsert silently overwrites a newer one and every ETag reads <c>"0"</c> — the split-brain the Orleans
/// contracts exist to prevent.
/// </summary>
/// <remarks>
/// The providers configure this themselves when they build their own store (<c>DatabaseProvider</c>). A store
/// handed in through <c>StoreFactory</c> — including the Aspire-provisioned keyed store — must be configured
/// with <see cref="Configure"/>; the providers check for it when they start and refuse a store that lacks it.
/// </remarks>
public static class OrleansSystemDocuments
{
    /// <summary>
    /// Maps the version property of every Orleans system document type (grain state, membership, reminders,
    /// grain directory, stream sequence) on <paramref name="options"/>. Table placement is left alone, so the
    /// documents share the store's table, discriminated by type name. Safe to apply to an application's own
    /// store: it touches only these internal types.
    /// </summary>
    public static void Configure(IDocumentStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.ConfigureDocument<GrainStateRecord>(cfg => cfg.MapVersionProperty(x => x.Version));
        options.ConfigureDocument<MembershipDocument>(cfg => cfg.MapVersionProperty(x => x.Version));
        options.ConfigureDocument<MembershipVersionDocument>(cfg => cfg.MapVersionProperty(x => x.Version));
        options.ConfigureDocument<ReminderDocument>(cfg => cfg.MapVersionProperty(x => x.Version));
        options.ConfigureDocument<GrainDirectoryDocument>(cfg => cfg.MapVersionProperty(x => x.Version));
        options.ConfigureDocument<StreamSequenceDocument>(cfg => cfg.MapVersionProperty(x => x.Version));
    }

    /// <summary>
    /// Fails fast when a supplied store has no version mapping for a document type the component CASes on. A
    /// store that does not expose its mappings (a custom <see cref="IDocumentStore"/>) cannot be checked and is
    /// trusted.
    /// </summary>
    internal static void EnsureVersioned(IDocumentStore store, string component, params Type[] documentTypes)
    {
        var mappings = store.GetMappings();
        if (mappings is null)
            return;

        var missing = documentTypes.FirstOrDefault(t => mappings.ResolveVersionMapping(t) is null);
        if (missing is not null)
            throw new InvalidOperationException(
                $"The store supplied to the Orleans {component} (StoreFactory) has no version mapping for " +
                $"'{missing.Name}', so its writes would not be compare-and-swap and concurrent silos could overwrite " +
                "each other. Configure that store with OrleansSystemDocuments.Configure(options).");
    }
}
