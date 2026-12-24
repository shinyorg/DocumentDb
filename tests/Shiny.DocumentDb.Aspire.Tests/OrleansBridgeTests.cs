using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Orleans.Hosting;
using Orleans.Runtime;
using Orleans.Storage;
using Shiny.DocumentDb.Aspire.Client;
using Shiny.DocumentDb.Hosting;
using Shiny.DocumentDb.Orleans;

namespace Shiny.DocumentDb.Aspire.Tests;

public class OrleansBridgeTests
{
    static HostApplicationBuilder CreateBuilder()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:orleans"] = "Data Source=:memory:",
            ["Shiny:DocumentDb:orleans:Provider"] = "Sqlite"
        });
        builder.AddDocumentStore("orleans");   // Aspire client → keyed IDocumentStore "orleans"
        return builder;
    }

    [Fact]
    public void UseAspireDocumentDb_WiresReminderStoreFactoryToKeyedStore()
    {
        var builder = CreateBuilder();
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb("orleans", DocumentDbOrleansFeatures.Reminders | DocumentDbOrleansFeatures.GrainStorage));

        using var sp = builder.Services.BuildServiceProvider();

        var options = sp.GetRequiredService<IOptions<DocumentDbReminderOptions>>().Value;
        Assert.NotNull(options.StoreFactory);

        var fromFactory = options.StoreFactory!(sp);
        Assert.Same(sp.GetRequiredKeyedService<IDocumentStore>("orleans"), fromFactory);
    }

    [Fact]
    public void UseAspireDocumentDb_WiresGrainStorageStoreFactoryToKeyedStore()
    {
        var builder = CreateBuilder();
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb("orleans", DocumentDbOrleansFeatures.GrainStorage));

        using var sp = builder.Services.BuildServiceProvider();

        var options = sp.GetRequiredService<IOptionsMonitor<DocumentDbGrainStorageOptions>>().Get("Default");
        Assert.NotNull(options.StoreFactory);
        Assert.Same(sp.GetRequiredKeyedService<IDocumentStore>("orleans"), options.StoreFactory!(sp));
    }

    [Fact]
    public void UseAspireDocumentDb_WiresStreamStoreFactoryToKeyedStore()
    {
        var builder = CreateBuilder();
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb("orleans", DocumentDbOrleansFeatures.Streams, streamProviderName: "Events"));

        using var sp = builder.Services.BuildServiceProvider();

        var options = sp.GetRequiredService<IOptionsMonitor<DocumentDbStreamOptions>>().Get("Events");
        Assert.NotNull(options.StoreFactory);
        Assert.Same(sp.GetRequiredKeyedService<IDocumentStore>("orleans"), options.StoreFactory!(sp));
    }

    [Fact]
    public void UseAspireDocumentDb_StreamTuningSurvivesButTheStoreStillComesFromAspire()
    {
        var builder = CreateBuilder();
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb(
                "orleans",
                DocumentDbOrleansFeatures.Streams,
                configureStreams: o =>
                {
                    o.TotalQueueCount = 16;
                    // An Aspire app has no business setting this, so it must lose to the keyed store rather
                    // than quietly opening a second connection to somewhere else.
                    o.DatabaseProvider = new Sqlite.SqliteDatabaseProvider("Data Source=:memory:");
                }));

        using var sp = builder.Services.BuildServiceProvider();

        var options = sp.GetRequiredService<IOptionsMonitor<DocumentDbStreamOptions>>().Get("Default");
        Assert.Equal(16, options.TotalQueueCount);
        Assert.Null(options.DatabaseProvider);
        Assert.Same(sp.GetRequiredKeyedService<IDocumentStore>("orleans"), options.StoreFactory!(sp));
    }

    [Fact]
    public void All_DoesNotIncludeStreams()
    {
        // Streams require row-level locking that SQLite and DuckDB do not have, and the silo refuses to start
        // without it. If Streams were folded into All, a working Aspire app on either would stop booting on a
        // package update — so this is asserted rather than left to a doc comment.
        Assert.False(DocumentDbOrleansFeatures.All.HasFlag(DocumentDbOrleansFeatures.Streams));
    }

    sealed class CounterState
    {
        public int Count { get; set; }
    }

    sealed class GrainState<T>(T state) : IGrainState<T>
    {
        public T State { get; set; } = state;
        public string ETag { get; set; } = null!;
        public bool RecordExists { get; set; }
    }

    [Fact]
    public void UseAspireDocumentDb_GivesTheKeyedStoreTheOrleansVersionMappings()
    {
        var builder = CreateBuilder();
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb("orleans"));

        using var sp = builder.Services.BuildServiceProvider();
        var store = sp.GetRequiredKeyedService<IDocumentStore>("orleans");

        Assert.NotNull(store.GetVersionMapping(typeof(GrainStateRecord)));
    }

    [Fact]
    public async Task UseAspireDocumentDb_StaleGrainWrite_ThrowsInconsistentState()
    {
        var builder = CreateBuilder();
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb("orleans", DocumentDbOrleansFeatures.GrainStorage));

        using var sp = builder.Services.BuildServiceProvider();
        var storage = sp.GetRequiredKeyedService<IGrainStorage>("Default");
        var grain = GrainId.Create("counter", Guid.NewGuid().ToString("N"));

        var first = new GrainState<CounterState>(new CounterState { Count = 1 });
        await storage.WriteStateAsync("state", grain, first);
        Assert.Equal("1", first.ETag);

        var stale = new GrainState<CounterState>(new CounterState { Count = 99 }) { ETag = "1", RecordExists = true };

        first.State.Count = 2;
        await storage.WriteStateAsync("state", grain, first);
        Assert.Equal("2", first.ETag);

        await Assert.ThrowsAsync<InconsistentStateException>(() => storage.WriteStateAsync("state", grain, stale));
    }

    [Fact]
    public void A_KeyedStore_Without_The_Mappings_Is_Refused_Rather_Than_Run_Without_Cas()
    {
        // A keyed store registered straight through the core (not the Aspire client) never sees the named
        // options, so it has no version mappings: the provider must refuse it instead of silently losing CAS.
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDocumentStore("plain", o => o.DatabaseProvider = new Sqlite.SqliteDatabaseProvider("Data Source=:memory:"));
        builder.UseOrleans(silo => silo
            .UseLocalhostClustering()
            .UseAspireDocumentDb("plain", DocumentDbOrleansFeatures.GrainStorage));

        using var sp = builder.Services.BuildServiceProvider();
        var ex = Assert.Throws<InvalidOperationException>(() => sp.GetRequiredKeyedService<IGrainStorage>("Default"));
        Assert.Contains("OrleansSystemDocuments.Configure", ex.Message);
    }
}
