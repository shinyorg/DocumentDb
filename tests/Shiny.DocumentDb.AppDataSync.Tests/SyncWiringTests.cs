using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Shiny;
using Shiny.Data.Sync;
using Xunit;

namespace Shiny.DocumentDb.AppDataSync.Tests;


/// <summary>
/// End-to-end wiring via the real <c>SyncDocumentStore</c> extension: registry population, forwarder
/// resolution as a DI interceptor, and the startup serializer-equivalence validator.
/// </summary>
[Collection("ShinyJson")]
public class SyncWiringTests
{
    static ServiceProvider BuildProvider(out FakeDataSyncManager manager)
    {
        var fake = new FakeDataSyncManager();
        manager = fake;

        var services = new ServiceCollection();
        services.AddLogging();
        // Stand in for AddDocumentStore's registrations (options + store) and AddDataSync's manager.
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = new Shiny.DocumentDb.Sqlite.SqliteDatabaseProvider("Data Source=:memory:"),
            TableName = "documents"
        };
        services.AddSingleton(options);
        services.AddSingleton<IDocumentStore>(sp => new DocumentStore(options, sp));
        services.AddSingleton<IDataSyncManager>(fake);

        services.SyncDocumentStore(sync => sync.Sync<TodoItem>());
        return services.BuildServiceProvider();
    }


    [Fact]
    public async Task Forwarder_Is_Wired_As_Di_Interceptor()
    {
        using var sp = BuildProvider(out var manager);
        var store = sp.GetRequiredService<IDocumentStore>();

        var id = Guid.NewGuid();
        await store.Insert(new TodoItem { Id = id, Title = "wired" });

        var op = Assert.Single(manager.Queued);
        Assert.Equal(SyncVerb.Create, op.Verb);
        Assert.Equal(id.ToString(), op.Identifier);
    }


    [Fact]
    public async Task Startup_Serializer_Validation_Passes_For_Matching_Contract()
    {
        // DocumentDb default = camelCase; Shiny.Json default = camelCase. The validator should not throw.
        using var sp = BuildProvider(out _);
        var validators = sp.GetServices<IHostedService>().ToList();
        Assert.NotEmpty(validators);

        foreach (var v in validators)
            await v.StartAsync(CancellationToken.None);
    }


    [Fact]
    public void Registry_Is_Registered_And_Populated()
    {
        using var sp = BuildProvider(out _);
        var registry = sp.GetRequiredService<SyncDocumentRegistry>();
        Assert.True(registry.IsSynced(typeof(TodoItem)));
    }
}


[System.Text.Json.Serialization.JsonSourceGenerationOptions(PropertyNamingPolicy = System.Text.Json.Serialization.JsonKnownNamingPolicy.CamelCase)]
[System.Text.Json.Serialization.JsonSerializable(typeof(TodoItem))]
public partial class TodoSyncJsonContext : System.Text.Json.Serialization.JsonSerializerContext;


/// <summary>
/// The serializer check against stores that don't register <see cref="DocumentStoreOptions"/> - IndexedDB in
/// Blazor, Cosmos, LiteDB - which is the common case outside the relational providers.
/// </summary>
[Collection("ShinyJson")]
public class SyncSerializerValidatorTests
{
    static ServiceProvider BuildProviderWithoutStoreOptions(System.Text.Json.JsonSerializerOptions? json = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var options = new DocumentStoreOptions
        {
            DatabaseProvider = new Shiny.DocumentDb.Sqlite.SqliteDatabaseProvider("Data Source=:memory:"),
            TableName = "documents",
            JsonSerializerOptions = json
        };
        services.AddSingleton<IDocumentStore>(sp => new DocumentStore(options, sp));
        services.AddSingleton<IDataSyncManager>(new FakeDataSyncManager());

        services.SyncDocumentStore(sync => sync.Sync<TodoItem>());
        return services.BuildServiceProvider();
    }


    static SyncSerializerValidator Validator(ServiceProvider sp)
        => sp.GetServices<IHostedService>().OfType<SyncSerializerValidator>().Single();


    [Fact]
    public async Task Passes_When_The_Store_And_Sync_Agree_Without_DocumentStoreOptions_Registered()
    {
        // TodoSyncJsonContext declares camel case itself, which Shiny.Extensions.Serialization honours from 6.0.3
        using var scope = Json.CreateTestScope([TodoSyncJsonContext.Default]);
        using var sp = BuildProviderWithoutStoreOptions();

        await Validator(sp).StartAsync(CancellationToken.None);
    }


    [Fact]
    public async Task Uses_The_Stores_Own_Options()
    {
        using var scope = Json.CreateTestScope([TodoSyncJsonContext.Default]);
        var upper = new System.Text.Json.JsonSerializerOptions
        {
            PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.SnakeCaseUpper,
            TypeInfoResolver = TodoSyncJsonContext.Default
        };
        using var sp = BuildProviderWithoutStoreOptions(upper);

        Assert.Same(upper, sp.GetRequiredService<IDocumentStore>().JsonSerializerOptions);
        await Assert.ThrowsAsync<SyncSerializerMismatchException>(() => Validator(sp).StartAsync(CancellationToken.None));
    }
}
