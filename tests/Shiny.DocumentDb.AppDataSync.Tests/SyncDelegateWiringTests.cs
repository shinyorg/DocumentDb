using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Shiny.Data.Sync;
using Xunit;

namespace Shiny.DocumentDb.AppDataSync.Tests;


/// <summary>
/// Shiny.Data.Sync invokes every registered <see cref="IDataSyncDelegate"/> and takes the first OnConflict answer,
/// so <c>SyncDocumentStore</c> must replace the app's delegate registration, not sit beside it.
/// </summary>
[Collection("ShinyJson")]
public class SyncDelegateWiringTests
{
    sealed class CountingAppDelegate : IDataSyncDelegate
    {
        public int Received;
        public int Sent;

        public Task OnReceived(SyncReceivedItem item) { Interlocked.Increment(ref this.Received); return Task.CompletedTask; }
        public Task OnSent(SyncOperation operation, string? responseBody) { Interlocked.Increment(ref this.Sent); return Task.CompletedTask; }
        public Task OnError(SyncOperation operation, int statusCode, Exception ex) => Task.CompletedTask;
        public Task<ConflictResolution> OnConflict(SyncOperation operation, string remotePayload) => Task.FromResult(ConflictResolution.KeepLocal);
    }


    static ServiceCollection Services()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = new Shiny.DocumentDb.Sqlite.SqliteDatabaseProvider("Data Source=:memory:"),
            TableName = "documents"
        };
        services.AddSingleton(options);
        services.AddSingleton<IDocumentStore>(sp => new DocumentStore(options, sp));
        services.AddSingleton<IDataSyncManager>(new FakeDataSyncManager());
        return services;
    }


    static SyncOperation Operation(string payload) => new(
        Identifier: "op1",
        EndpointKey: typeof(TodoItem).FullName!,
        EntityIdentifier: "1",
        Verb: SyncVerb.Update,
        Payload: payload,
        State: SyncOperationState.ConflictPending,
        CreatedAt: DateTimeOffset.UtcNow,
        Attempts: 0,
        LastError: null
    );


    [Fact]
    public async Task App_Delegate_Is_Wrapped_Not_Duplicated()
    {
        var app = new CountingAppDelegate();
        var services = Services();
        // How AddDataSync<TDelegate> registers it: the concrete singleton + a forwarding interface factory.
        services.AddSingleton(app);
        services.AddSingleton<IDataSyncDelegate>(sp => sp.GetRequiredService<CountingAppDelegate>());

        services.SyncDocumentStore(sync => sync.Sync<TodoItem>(o => o.UseMergePatchConflicts = true));
        using var sp = services.BuildServiceProvider();

        // Simulate the Shiny.Data.Sync dispatch loop, which calls every registered delegate.
        var delegates = sp.GetServices<IDataSyncDelegate>().ToList();
        var only = Assert.Single(delegates);
        Assert.IsType<DocumentStoreSyncDelegate>(only);

        var id = Guid.NewGuid();
        foreach (var d in delegates)
            await d.OnReceived(new SyncReceivedItem(typeof(TodoItem).FullName!, typeof(TodoItem), new TodoItem { Id = id, Title = "t" }, "{}", SyncVerb.Create, id.ToString()));

        Assert.Equal(1, app.Received);
        Assert.NotNull(await sp.GetRequiredService<IDocumentStore>().Get<TodoItem>(id));

        // The merge resolver answers — the app's KeepLocal does not pre-empt it.
        var resolution = await only.OnConflict(
            Operation("""{"id":"1","title":"client","completed":false}"""),
            """{"id":"1","title":"server","completed":true}"""
        );
        Assert.Equal(ConflictAction.UseMerged, resolution.Action);
        Assert.Contains("client", resolution.MergedPayload);

        foreach (var hosted in sp.GetServices<IHostedService>().OfType<SyncDelegateRegistrationValidator>())
            await hosted.StartAsync(CancellationToken.None);
    }


    [Fact]
    public async Task Without_Merge_Patch_The_App_Delegate_Resolves_Conflicts()
    {
        var app = new CountingAppDelegate();
        var services = Services();
        services.AddSingleton<IDataSyncDelegate>(app);
        services.SyncDocumentStore(sync => sync.Sync<TodoItem>());
        using var sp = services.BuildServiceProvider();

        var only = Assert.Single(sp.GetServices<IDataSyncDelegate>());
        var resolution = await only.OnConflict(Operation("{}"), "{}");
        Assert.Equal(ConflictAction.KeepLocal, resolution.Action);

        await only.OnSent(Operation("{}"), null);
        Assert.Equal(1, app.Sent);
    }


    [Fact]
    public async Task Delegate_Registered_After_SyncDocumentStore_Fails_At_Startup()
    {
        var services = Services();
        services.SyncDocumentStore(sync => sync.Sync<TodoItem>());
        services.AddSingleton<IDataSyncDelegate>(new CountingAppDelegate());
        using var sp = services.BuildServiceProvider();

        var validator = sp.GetServices<IHostedService>().OfType<SyncDelegateRegistrationValidator>().Single();
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => validator.StartAsync(CancellationToken.None));
        Assert.Contains("AddDataSync", ex.Message);
    }
}
