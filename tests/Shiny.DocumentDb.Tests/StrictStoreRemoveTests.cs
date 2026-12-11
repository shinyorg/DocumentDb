using System.Text.Json;
using System.Text.Json.Serialization;
using Shiny.DocumentDb.LiteDb;
using Shiny.DocumentDb.Sqlite;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// A shared store whose JSON options belong to the app, with no reflection fallback, holding a library's documents
/// that the library writes with its own <see cref="JsonSerializerContext"/> (Shiny.Actors' reminders are the case
/// that found this). <c>Remove&lt;T&gt;</c> takes no <c>JsonTypeInfo</c>, so removing one by id must not need the
/// store's options to resolve the type. The relational store never asked for it; the
/// <see cref="DocumentProviderBase"/> stores (LiteDB, IndexedDB, MongoDB, Cosmos...) threw.
/// </summary>
public abstract class StrictStoreRemoveTestsBase
{
    /// <summary>A strict store whose resolver (<see cref="TestJsonContext"/>) has never heard of <see cref="ForeignDoc"/>.</summary>
    protected abstract IDocumentStore CreateStrictStore();

    protected static JsonSerializerOptions AppJsonOptions() => new() { TypeInfoResolver = TestJsonContext.Default };

    [Fact]
    public async Task Remove_By_Id_Works_For_A_Type_The_Store_Options_Cannot_Resolve()
    {
        var store = this.CreateStrictStore();
        using var _ = (IDisposable)store;
        var info = ForeignJsonContext.Default.ForeignDoc;

        await store.Insert(new ForeignDoc { Id = "f1", Name = "one" }, info);
        await store.Insert(new ForeignDoc { Id = "f2", Name = "two" }, info);

        Assert.True(await store.Remove<ForeignDoc>("f1"));
        Assert.False(await store.Remove<ForeignDoc>("missing"));

        Assert.Null(await store.Get("f1", info));
        Assert.NotNull(await store.Get("f2", info));
    }
}


public class SqliteStrictStoreRemoveTests : StrictStoreRemoveTestsBase
{
    protected override IDocumentStore CreateStrictStore() => new DocumentStore(new DocumentStoreOptions
    {
        DatabaseProvider = new SqliteDatabaseProvider("Data Source=:memory:"),
        TableName = $"t{Guid.NewGuid():N}",
        JsonSerializerOptions = AppJsonOptions(),
        UseReflectionFallback = false
    });
}


[Collection("LiteDB")]
public class LiteDbStrictStoreRemoveTests : StrictStoreRemoveTestsBase
{
    protected override IDocumentStore CreateStrictStore() => new LiteDbDocumentStore(new LiteDbDocumentStoreOptions
    {
        ConnectionString = $"Filename={Path.GetTempFileName()};Connection=direct",
        CollectionName = $"t{Guid.NewGuid():N}",
        JsonSerializerOptions = AppJsonOptions(),
        UseReflectionFallback = false
    });
}


public class ForeignDoc
{
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
}


[JsonSerializable(typeof(ForeignDoc))]
public partial class ForeignJsonContext : JsonSerializerContext;
