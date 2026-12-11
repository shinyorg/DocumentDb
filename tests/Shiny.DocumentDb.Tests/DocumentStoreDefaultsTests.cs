using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.LiteDb;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.Tests;

// DocumentStoreDefaults is process-wide, so these run on their own rather than beside the rest of the suite
[CollectionDefinition(nameof(DocumentStoreDefaultsTests), DisableParallelization = true)]
public sealed class DocumentStoreDefaultsCollection;


[Collection(nameof(DocumentStoreDefaultsTests))]
public sealed class DocumentStoreDefaultsTests : IDisposable
{
    readonly JsonSerializerOptions original = DocumentStoreDefaults.JsonSerializerOptions;

    public void Dispose() => DocumentStoreDefaults.JsonSerializerOptions = this.original;


    [Fact]
    public void Stores_Without_Options_Copy_The_Camel_Case_Default()
    {
        using var sqlite = Sqlite();
        using var lite = LiteDb();

        foreach (var store in new IDocumentStore[] { sqlite, lite })
        {
            Assert.Same(JsonNamingPolicy.CamelCase, store.JsonSerializerOptions.PropertyNamingPolicy);
            Assert.NotSame(DocumentStoreDefaults.JsonSerializerOptions, store.JsonSerializerOptions);
        }
    }


    [Fact]
    public void A_Custom_Default_Reaches_Stores_Without_Options_Of_Their_Own()
    {
        DocumentStoreDefaults.JsonSerializerOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower
        };
        using var sqlite = Sqlite();
        using var lite = LiteDb();

        Assert.Same(JsonNamingPolicy.SnakeCaseLower, sqlite.JsonSerializerOptions.PropertyNamingPolicy);
        Assert.Same(JsonNamingPolicy.SnakeCaseLower, lite.JsonSerializerOptions.PropertyNamingPolicy);

        // the relational default still adds its reflection resolver on top of the custom default
        Assert.NotNull(sqlite.JsonSerializerOptions.TypeInfoResolver);
    }


    [Fact]
    public void A_Stores_Own_Options_Win_Over_The_Default()
    {
        DocumentStoreDefaults.JsonSerializerOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower
        };
        var own = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.KebabCaseLower };
        using var sqlite = Sqlite(own);

        Assert.Same(own, sqlite.JsonSerializerOptions);
    }


    [Fact]
    public void A_Custom_Store_That_Does_Not_Override_Gets_The_Default()
    {
        IDocumentStore store = new MinimalStore();
        Assert.Same(DocumentStoreDefaults.JsonSerializerOptions, store.JsonSerializerOptions);
    }


    [Fact]
    public void The_Default_Cannot_Be_Null()
        => Assert.Throws<ArgumentNullException>(() => DocumentStoreDefaults.JsonSerializerOptions = null!);


    static SqliteDocumentStore Sqlite(JsonSerializerOptions? json = null) => new(new DocumentStoreOptions
    {
        DatabaseProvider = new SqliteDatabaseProvider($"Data Source=Defaults_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"),
        JsonSerializerOptions = json
    });


    static LiteDbDocumentStore LiteDb() => new(new LiteDbDocumentStoreOptions
    {
        ConnectionString = "Filename=:memory:"
    });


    // implements IDocumentStore without JsonSerializerOptions, as a store written before the property existed does
    sealed class MinimalStore : DocumentProviderBase, IDocumentStore
    {
        protected override InterceptorPipeline Interceptors => new();
        protected override DocumentMappingRegistry Mappings { get; } = new();
        protected override IdAccessorCache IdCache { get; } = new();
        protected override JsonTypeInfo<T>? ResolveTypeInfo<T>(JsonTypeInfo<T>? provided) where T : class => provided;
        protected override string ResolveDocumentTypeName<T>() where T : class => typeof(T).Name;

        const string Unused = "This store only exists to read JsonSerializerOptions.";
        public IDocumentQuery<T> Query<T>(JsonTypeInfo<T>? jsonTypeInfo = null) where T : class => throw new NotSupportedException(Unused);
        public Task Insert<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<int> BatchInsert<T>(IEnumerable<T> documents, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task Update<T>(T document, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task Upsert<T>(T patch, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<bool> SetProperty<T>(object id, Expression<Func<T, object>> property, object? value, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<bool> RemoveProperty<T>(object id, Expression<Func<T, object>> property, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<T?> Get<T>(object id, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<JsonPatchDocument<T>?> GetDiff<T>(object id, T modified, JsonTypeInfo<T>? jsonTypeInfo = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<IReadOnlyList<T>> Query<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public IAsyncEnumerable<T> QueryStream<T>(string whereClause, JsonTypeInfo<T>? jsonTypeInfo = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<int> Count<T>(string? whereClause = null, object? parameters = null, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<bool> Remove<T>(object id, CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
        public Task<int> Clear<T>(CancellationToken cancellationToken = default) where T : class => throw new NotSupportedException(Unused);
    }
}
