using System.Net;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Shiny.DocumentDb.AspNetCore.OData;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.OData.Tests;

/// <summary>
/// The mapped OData endpoint over Microsoft's parser: nested <c>$select</c> survives the adapter, and a filter
/// the engine cannot bind is a 400, never a 500.
/// </summary>
public class ODataEndpointTests : IAsyncLifetime
{
    WebApplication app = null!;
    HttpClient client = null!;

    public async ValueTask InitializeAsync()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseTestServer();
        builder.Services.AddDocumentStore(o =>
        {
            o.DatabaseProvider = new SqliteDatabaseProvider($"Data Source=odata_{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
            o.JsonSerializerOptions = TestJsonContext.Default.Options;
        });
        builder.Services.AddDocumentODataEndpoints(o => o.EntitySet<Customer>("customers"));

        this.app = builder.Build();
        this.app.MapDocumentODataEntitySet<Customer>("/odata/customers");
        await this.app.StartAsync();

        var store = this.app.Services.GetRequiredService<IDocumentStore>();
        await store.Insert(new Customer
        {
            Id = "1", Name = "Alice", Country = "CA", Tier = CustomerTier.Gold, LastOrder = new DateTime(2026, 5, 1),
            Address = new Address { City = "Toronto", State = "ON" }
        }, TestJsonContext.Default.Customer);
        await store.Insert(new Customer
        {
            Id = "2", Name = "Bob", Country = "US", Address = new Address { City = "Seattle", State = "WA" }
        }, TestJsonContext.Default.Customer);

        this.client = this.app.GetTestClient();
    }

    public async ValueTask DisposeAsync()
    {
        await this.app.StopAsync();
        await this.app.DisposeAsync();
    }

    async Task<JsonArray> Values(string query)
    {
        var response = await this.client.GetAsync("/odata/customers?" + query);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = JsonNode.Parse(await response.Content.ReadAsStringAsync())!;
        return body["value"]!.AsArray();
    }

    [Fact]
    public async Task Nested_Select_Returns_The_Nested_Field()
    {
        var values = await this.Values("$filter=Name eq 'Alice'&$select=Name,Address/City");

        var row = Assert.Single(values)!;
        Assert.Equal("Toronto", row["Address"]!["City"]!.GetValue<string>());
        Assert.Null(row["City"]);
    }

    [Fact]
    public async Task Year_Of_A_Nullable_Date_Works_Over_Http()
    {
        var values = await this.Values("$filter=year(LastOrder) eq 2026");
        Assert.Equal("Alice", Assert.Single(values)!["Name"]!.GetValue<string>());
    }

    [Fact]
    public async Task Enum_Literal_Binds()
    {
        var values = await this.Values("$filter=Tier eq Shiny.DocumentDb.OData.Tests.CustomerTier'Gold'");
        Assert.Equal("Alice", Assert.Single(values)!["Name"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("$filter=Name gt 'a'")]
    [InlineData("$filter=ExternalId eq 'not-a-guid'")]
    [InlineData("$orderby=NoSuchField")]
    public async Task Unbindable_Queries_Are_400(string query)
    {
        var response = await this.client.GetAsync("/odata/customers?" + query);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }
}
