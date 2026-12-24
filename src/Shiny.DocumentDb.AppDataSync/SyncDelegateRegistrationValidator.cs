using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Shiny.Data.Sync;

namespace Shiny.DocumentDb.AppDataSync;


/// <summary>
/// Startup check: <c>SyncDocumentStore</c> folds the app's <see cref="IDataSyncDelegate"/> registrations into
/// <see cref="DocumentStoreSyncDelegate"/>. One registered after it (an <c>AddDataSync</c> call placed after
/// <c>SyncDocumentStore</c>) would be invoked by Shiny.Data.Sync alongside the wrapper — every event twice, and
/// its <c>OnConflict</c> answer possibly pre-empting the merge-patch resolver — so that ordering fails at host
/// start instead of misbehaving at sync time.
/// </summary>
sealed class SyncDelegateRegistrationValidator(IServiceProvider services) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var stray = services
            .GetServices<IDataSyncDelegate>()
            .FirstOrDefault(d => d is not DocumentStoreSyncDelegate);

        if (stray is not null)
            throw new InvalidOperationException(
                $"'{stray.GetType().FullName}' is registered as an IDataSyncDelegate after SyncDocumentStore(...). " +
                "Call SyncDocumentStore after AddDataSync so the app delegate is wrapped by the store delegate " +
                "instead of running beside it."
            );

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
