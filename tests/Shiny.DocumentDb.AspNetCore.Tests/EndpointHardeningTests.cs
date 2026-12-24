using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.AspNetCore.Tests;

/// <summary>
/// Regression tests for the write paths' id binding, conflict mapping, startup validation and the SSE framing.
/// </summary>
public class EndpointHardeningTests
{
    static StringContent Body(object value, JsonSerializerOptions options)
        => new(JsonSerializer.Serialize(value, options), Encoding.UTF8, "application/json");

    static StringContent Raw(string json) => new(json, Encoding.UTF8, "application/json");

    static EndpointFixture Scoped() => new(o => o
        .Scope<ICustomerContext>((customer, _) => x => x.CustomerId == customer.CustomerId));

    // ── PUT id binding ──────────────────────────────────────────────────

    [Fact]
    public async Task Put_WithABodyIdNamingAnotherDocument_Is400_AndTouchesNeither()
    {
        await using var fixture = Scoped();
        await fixture.Seed();

        // acme owns o1; o3 belongs to globex. A PUT to acme's own o1 whose body names o3 must not take it over.
        var response = await fixture.Client("acme").PutAsync("/orders/o1",
            Body(new Order { Id = "o3", Status = "hijacked", CustomerId = "acme", Total = 1m }, fixture.JsonContext.Options));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);

        var o3 = await fixture.Store.Get<Order>("o3", fixture.JsonContext.Order, TestContext.Current.CancellationToken);
        Assert.Equal("globex", o3!.CustomerId);
        Assert.Equal("open", o3.Status);

        var o1 = await fixture.Store.Get<Order>("o1", fixture.JsonContext.Order, TestContext.Current.CancellationToken);
        Assert.Equal("open", o1!.Status);
    }

    [Fact]
    public async Task Put_WithNoBodyId_TakesTheRouteId()
    {
        await using var fixture = new EndpointFixture();
        await fixture.Seed();

        var response = await fixture.Client().PutAsync("/orders/o1",
            Raw("""{"status":"closed","customerId":"acme","total":42}"""));

        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);

        var o1 = await fixture.Store.Get<Order>("o1", fixture.JsonContext.Order, TestContext.Current.CancellationToken);
        Assert.Equal("closed", o1!.Status);
        Assert.Equal(42m, o1.Total);
    }

    // ── PATCH id binding + scope-before-write ───────────────────────────

    [Fact]
    public async Task Patch_WithAnIdInTheBody_StillWritesTheRouteDocument()
    {
        await using var fixture = Scoped();
        await fixture.Seed();

        // The patch names globex's o3; the write must land on the route's o1, never on o3.
        var response = await fixture.Client("acme").PatchAsync("/orders/o1",
            Raw("""{"id":"o3","status":"patched"}"""));

        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);

        var o3 = await fixture.Store.Get<Order>("o3", fixture.JsonContext.Order, TestContext.Current.CancellationToken);
        Assert.Equal("open", o3!.Status);
        Assert.Equal("globex", o3.CustomerId);

        var o1 = await fixture.Store.Get<Order>("o1", fixture.JsonContext.Order, TestContext.Current.CancellationToken);
        Assert.Equal("patched", o1!.Status);
    }

    [Fact]
    public async Task Patch_ThatWouldLeaveTheScope_IsRefusedBeforeAnythingIsWritten()
    {
        await using var fixture = Scoped();
        await fixture.Seed();

        var response = await fixture.Client("acme").PatchAsync("/orders/o1",
            Raw("""{"customerId":"globex","status":"moved"}"""));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);

        // Nothing was committed: the document is still acme's, unchanged.
        var o1 = await fixture.Store.Get<Order>("o1", fixture.JsonContext.Order, TestContext.Current.CancellationToken);
        Assert.Equal("acme", o1!.CustomerId);
        Assert.Equal("open", o1.Status);
    }

    // ── POST conflicts ──────────────────────────────────────────────────

    [Fact]
    public async Task Post_WithATakenId_Is409()
    {
        await using var fixture = new EndpointFixture();
        await fixture.Seed();

        var response = await fixture.Client().PostAsync("/orders",
            Body(new Order { Id = "o1", Status = "open", CustomerId = "acme", Total = 1m }, fixture.JsonContext.Options));

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
    }

    [Fact]
    public async Task Post_ViolatingAUniqueIndex_Is409()
    {
        await using var fixture = new EndpointFixture(
            configureStore: o => o.ConfigureDocument<Order>(cfg => cfg.MapUniqueIndex(x => x.Notes)));
        await fixture.Seed();

        var response = await fixture.Client().PostAsync("/orders",
            Body(new Order { Id = "o9", Status = "open", CustomerId = "acme", Total = 1m, Notes = "first" }, fixture.JsonContext.Options));

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
    }

    // ── Startup validation ──────────────────────────────────────────────

    [Fact]
    public async Task ScopedScopeService_ValidatesAtStartup_UnderValidateScopes()
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = Environments.Development });
        builder.Logging.ClearProviders();
        builder.WebHost.UseTestServer();
        builder.Host.UseDefaultServiceProvider(o =>
        {
            o.ValidateScopes = true;
            o.ValidateOnBuild = true;
        });

        builder.Services.AddHttpContextAccessor();
        builder.Services.AddScoped<ICustomerContext, CustomerContext>();
        builder.Services.AddDocumentStore(o =>
            o.DatabaseProvider = new SqliteDatabaseProvider($"Data Source=rest_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));

        await using var app = builder.Build();

        // Resolving a scoped service from the root provider throws under ValidateScopes; the startup check must
        // only ask whether the service is registered.
        app.MapDocuments<Order>("/orders", o =>
            o.Scope<ICustomerContext>((customer, _) => x => x.CustomerId == customer.CustomerId));

        var missing = Assert.Throws<InvalidOperationException>(() =>
            app.MapDocuments<Order>("/other", o => o.Scope<IDisposable>((_, _) => x => true)));
        Assert.Contains("IDisposable", missing.Message, StringComparison.Ordinal);
    }

    // ── SSE framing ─────────────────────────────────────────────────────

    [Fact]
    public async Task Stream_HeartbeatsNeverCorruptEventFrames()
    {
        await using var fixture = new EndpointFixture(o =>
        {
            o.Operations = DocumentEndpoints.Read | DocumentEndpoints.Stream;
            o.StreamHeartbeat = TimeSpan.FromMilliseconds(1);
        });

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(30));

        var response = await fixture.Client().GetAsync("/orders/stream", HttpCompletionOption.ResponseHeadersRead, cts.Token);
        var stream = await response.Content.ReadAsStreamAsync(cts.Token);

        const int count = 40;
        var reader = ReadFrames(stream, count, cts.Token);

        await Task.Delay(200, cts.Token);
        for (var i = 0; i < count; i++)
        {
            await fixture.Store.Insert(
                new Order { Id = $"f{i}", Status = "open", CustomerId = "acme", Total = i, Notes = new string('x', 2048) },
                fixture.JsonContext.Order,
                cts.Token);
        }

        var frames = await reader;
        Assert.Equal(count, frames.Count);
        Assert.All(frames, frame =>
        {
            // Every event frame is exactly "event: insert" + one parseable data line — a keep-alive comment
            // spliced into the middle would show up as an extra or broken line.
            Assert.Equal(2, frame.Length);
            Assert.Equal("event: insert", frame[0]);
            Assert.StartsWith("data: ", frame[1], StringComparison.Ordinal);
            Assert.NotNull(JsonNode.Parse(frame[1]["data: ".Length..]));
        });

        cts.Cancel();
    }

    static async Task<List<string[]>> ReadFrames(Stream stream, int expected, CancellationToken ct)
    {
        var frames = new List<string[]>();
        var current = new List<string>();
        using var reader = new StreamReader(stream);

        while (frames.Count < expected && !ct.IsCancellationRequested)
        {
            var line = await reader.ReadLineAsync(ct);
            if (line is null)
                break;

            if (line.Length == 0)
            {
                var isEvent = current.Any(l => l.StartsWith("event:", StringComparison.Ordinal));
                if (isEvent)
                    frames.Add(current.ToArray());
                current.Clear();
            }
            else if (!line.StartsWith(':'))
            {
                current.Add(line);
            }
        }
        return frames;
    }
}
