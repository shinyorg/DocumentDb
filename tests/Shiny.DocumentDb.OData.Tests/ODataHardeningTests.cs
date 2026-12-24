using System.Text.Json.Nodes;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.OData.Tests;

/// <summary>
/// Regression tests for nested <c>$select</c>, date functions over nullable dates, and malformed filters being
/// reported as the caller's error (ArgumentException → 400) rather than escaping as server faults.
/// </summary>
public class ODataHardeningTests : IAsyncLifetime
{
    static readonly Guid AliceExternalId = Guid.Parse("8b0f8a3e-4b4c-4c58-9d07-0d0c39a3f9a1");
    IDocumentStore store = null!;

    public async ValueTask InitializeAsync()
    {
        this.store = new DocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider("Data Source=:memory:"),
            TableName = "customers",
            JsonSerializerOptions = TestJsonContext.Default.Options
        });

        await this.store.Insert(new Customer
        {
            Id = "1", Name = "Alice", Country = "CA", Age = 30, ExternalId = AliceExternalId, Tier = CustomerTier.Gold,
            LastOrder = new DateTime(2026, 5, 1), Address = new Address { City = "Toronto", State = "ON" }
        });
        await this.store.Insert(new Customer
        {
            Id = "2", Name = "Bob", Country = "US", Age = 40, ExternalId = Guid.NewGuid(),
            LastOrder = new DateTime(2025, 7, 1), Address = new Address { City = "Seattle", State = "WA" }
        });
        await this.store.Insert(new Customer
        {
            Id = "3", Name = "Carol", Country = "CA", Age = 25, ExternalId = Guid.NewGuid(),
            LastOrder = null, Address = new Address { City = "Vancouver", State = "BC" }
        });
    }

    public ValueTask DisposeAsync()
    {
        (this.store as IDisposable)?.Dispose();
        return ValueTask.CompletedTask;
    }

    Task<ODataResult> Run(string query)
    {
        var model = ODataQueryModelParser.ParseQueryString(query);
        return ODataDocumentQuery.Execute<Customer>(this.store, model, TestJsonContext.Default.Customer);
    }

    static string Name(JsonNode node) => node["Name"]!.GetValue<string>();

    [Fact]
    public async Task Nested_Select_Projects_The_Nested_Field_Under_Its_Parent()
    {
        var r = await this.Run("$filter=Name eq 'Alice'&$select=Name,Address/City");

        var obj = Assert.IsType<JsonObject>(Assert.Single(r.Value));
        Assert.Equal("Alice", obj["Name"]!.GetValue<string>());
        var address = Assert.IsType<JsonObject>(obj["Address"]);
        Assert.Equal("Toronto", address["City"]!.GetValue<string>());
        Assert.False(address.ContainsKey("State"));
        Assert.False(obj.ContainsKey("City"));
    }

    [Fact]
    public async Task Nested_Select_Merges_Siblings_Into_One_Object()
    {
        var r = await this.Run("$filter=Name eq 'Bob'&$select=Address/City,Address/State");

        var address = Assert.IsType<JsonObject>(Assert.Single(r.Value)["Address"]);
        Assert.Equal("Seattle", address["City"]!.GetValue<string>());
        Assert.Equal("WA", address["State"]!.GetValue<string>());
    }

    [Fact]
    public async Task Year_Over_A_Nullable_Date_Filters_And_Skips_Nulls()
    {
        var r = await this.Run("$filter=year(LastOrder) eq 2026");
        Assert.Equal(["Alice"], r.Value.Select(Name).ToArray());
    }

    [Fact]
    public async Task Ordered_Comparison_On_Text_Is_A_Caller_Error()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => this.Run("$filter=Name gt 'a'"));
    }

    [Fact]
    public async Task A_Malformed_Guid_Literal_Is_A_Caller_Error()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => this.Run("$filter=ExternalId eq 'not-a-guid'"));
    }

    [Fact]
    public async Task A_Valid_Guid_Literal_Matches()
    {
        var r = await this.Run($"$filter=ExternalId eq '{AliceExternalId}'");
        Assert.Equal(["Alice"], r.Value.Select(Name).ToArray());
    }

    [Fact]
    public async Task Enum_Literals_Bind_By_Name_And_Unknown_Members_Are_A_Caller_Error()
    {
        var r = await this.Run("$filter=Tier eq 'Gold'");
        Assert.Equal(["Alice"], r.Value.Select(Name).ToArray());

        await Assert.ThrowsAsync<ArgumentException>(() => this.Run("$filter=Tier eq 'Platinum'"));
    }
}
