using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Shiny.Data.Sync;

namespace Shiny.DocumentDb.AppDataSync;


/// <summary>
/// Declares which document types participate in sync. Each type must already have a registered
/// Shiny.Data.Sync endpoint (via <c>AddDataSync(... RegisterEndpoint&lt;T&gt; ...)</c>).
/// </summary>
public interface ISyncDocumentBuilder
{
    /// <summary>
    /// Bridges a DocumentDb type to its registered Shiny.Data.Sync endpoint. Local writes to the type
    /// are auto-enqueued to the outbox; pulled changes are auto-applied to the store.
    /// </summary>
    ISyncDocumentBuilder Sync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T>(
        Action<SyncDocumentOptions<T>>? configure = null
    ) where T : class, ISyncEntity;
}


public static class SyncDocumentStoreExtensions
{
    /// <summary>
    /// Wires the outbound write-forwarder and the inbound apply delegate onto an existing
    /// <c>AddDocumentStore</c> + <c>AddDataSync</c> registration, then lets you declare which document
    /// types participate via <see cref="ISyncDocumentBuilder.Sync{T}"/>.
    /// </summary>
    public static IServiceCollection SyncDocumentStore(
        this IServiceCollection services,
        Action<ISyncDocumentBuilder> configure
    )
    {
        ArgumentNullException.ThrowIfNull(configure);

        var registry = new SyncDocumentRegistry();
        configure(new SyncDocumentBuilder(registry));
        services.AddSingleton(registry);

        // Outbound: the forwarder is a per-document + bulk interceptor resolved by the store's pipeline.
        services.AddSingleton<SyncWriteForwarder>();
        services.AddSingleton<IDocumentInterceptor>(sp => sp.GetRequiredService<SyncWriteForwarder>());
        services.AddSingleton<IDocumentBulkInterceptor>(sp => sp.GetRequiredService<SyncWriteForwarder>());

        // Inbound: Shiny.Data.Sync calls EVERY registered IDataSyncDelegate (and takes the first OnConflict
        // answer), so the app's delegate(s) must be taken out of the container and wrapped — leaving them in would
        // run every event twice and let the app's OnConflict pre-empt the merge-patch resolver. Call this after
        // AddDataSync; a delegate registered later is caught by the startup check below.
        var appDelegates = services
            .Where(d => d.ServiceType == typeof(IDataSyncDelegate) && !d.IsKeyedService)
            .ToArray();

        foreach (var descriptor in appDelegates)
            services.Remove(descriptor);

        services.AddSingleton<IDataSyncDelegate>(sp =>
        {
            var inner = appDelegates
                .Select(descriptor => Instantiate(sp, descriptor))
                .OfType<IDataSyncDelegate>()
                .ToArray();

            return ActivatorUtilities.CreateInstance<DocumentStoreSyncDelegate>(
                sp,
                sp.GetRequiredService<IDocumentStore>(),
                sp.GetRequiredService<SyncDocumentRegistry>(),
                (IReadOnlyList<IDataSyncDelegate>)inner
            );
        });
        services.AddHostedService<SyncDelegateRegistrationValidator>();

        // Startup: enforce the shared-serializer contract (Hard edge #5).
        services.AddHostedService<SyncSerializerValidator>();
        return services;
    }


    static object? Instantiate(IServiceProvider sp, ServiceDescriptor descriptor)
    {
        if (descriptor.ImplementationInstance != null)
            return descriptor.ImplementationInstance;
        if (descriptor.ImplementationFactory != null)
            return descriptor.ImplementationFactory(sp);
        if (descriptor.ImplementationType != null)
            return ActivatorUtilities.CreateInstance(sp, descriptor.ImplementationType);
        return null;
    }


    sealed class SyncDocumentBuilder(SyncDocumentRegistry registry) : ISyncDocumentBuilder
    {
        [UnconditionalSuppressMessage("AOT", "IL2026:RequiresUnreferencedCode", Justification = "The serializer-equivalence probe path is annotated with DynamicallyAccessedMembers on T and only runs at startup validation; types are user-constructed.")]
        [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "The serializer-equivalence probe path is annotated with DynamicallyAccessedMembers on T and only runs at startup validation; types are user-constructed.")]
        public ISyncDocumentBuilder Sync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] T>(
            Action<SyncDocumentOptions<T>>? configure = null
        ) where T : class, ISyncEntity
        {
            var opts = new SyncDocumentOptions<T>();
            configure?.Invoke(opts);

            registry.Add(SyncDocumentRegistration.Create(opts));
            return this;
        }
    }
}
