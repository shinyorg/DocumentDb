using System.Text.Json;
using Shiny.DocumentDb.Extensions.AI.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Extensions.AI.Tests;

public class QueryToolTests
{
    [Fact]
    public async Task Returns_All_Documents_Without_Filter()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var result = await fixture.InvokeTool("customer_query", new());

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(3, doc.RootElement.GetProperty("count").GetInt32());
        Assert.Equal(3, doc.RootElement.GetProperty("documents").GetArrayLength());
    }

    [Fact]
    public async Task Filters_By_Equality()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            field = "name",
            op = "eq",
            value = "Alice"
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(1, doc.RootElement.GetProperty("count").GetInt32());
        Assert.Equal("Alice", doc.RootElement.GetProperty("documents")[0].GetProperty("name").GetString());
    }

    [Fact]
    public async Task Filters_With_GreaterThan()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            field = "age",
            op = "gt",
            value = 28
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Filters_With_And_Combinator()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            and = new object[]
            {
                new { field = "age", op = "gte", value = 25 },
                new { field = "age", op = "lte", value = 30 }
            }
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Filters_With_Or_Combinator()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            or = new object[]
            {
                new { field = "name", op = "eq", value = "Alice" },
                new { field = "name", op = "eq", value = "Carol" }
            }
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Filters_With_Not_Combinator()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            not = new { field = "name", op = "eq", value = "Alice" }
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Filters_With_Contains()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            field = "name",
            op = "contains",
            value = "li"
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(1, doc.RootElement.GetProperty("count").GetInt32());
        Assert.Equal("Alice", doc.RootElement.GetProperty("documents")[0].GetProperty("name").GetString());
    }

    [Fact]
    public async Task Filters_With_StartsWith()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            field = "name",
            op = "startsWith",
            value = "Bo"
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(1, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Filters_With_In_Operator()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var filter = JsonSerializer.SerializeToElement(new
        {
            field = "name",
            op = "in",
            value = new[] { "Alice", "Carol" }
        });

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["filter"] = filter
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Supports_OrderBy_Ascending()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["orderBy"] = "age",
            ["orderDirection"] = "asc"
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        var docs = doc.RootElement.GetProperty("documents");
        Assert.Equal("Bob", docs[0].GetProperty("name").GetString());
        Assert.Equal("Carol", docs[2].GetProperty("name").GetString());
    }

    [Fact]
    public async Task Supports_OrderBy_Descending()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["orderBy"] = "age",
            ["orderDirection"] = "desc"
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        var docs = doc.RootElement.GetProperty("documents");
        Assert.Equal("Carol", docs[0].GetProperty("name").GetString());
    }

    [Fact]
    public async Task Supports_Pagination()
    {
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["limit"] = JsonSerializer.SerializeToElement(2),
            ["offset"] = JsonSerializer.SerializeToElement(0)
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
        Assert.Equal(2, doc.RootElement.GetProperty("limit").GetInt32());
        Assert.Equal(0, doc.RootElement.GetProperty("offset").GetInt32());
    }

    [Fact]
    public async Task Clamps_Limit_To_MaxPageSize()
    {
        using var fixture = new AIToolsFixture(
            configureCustomer: b => b.MaxPageSize(2));
        await fixture.SeedCustomers();

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["limit"] = JsonSerializer.SerializeToElement(999)
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("limit").GetInt32());
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Accepts_Numbers_Sent_As_Strings()
    {
        // Models frequently quote numeric arguments; that must page, not throw out of the tool.
        using var fixture = new AIToolsFixture();
        await fixture.SeedCustomers();

        var result = await fixture.InvokeTool("customer_query", new()
        {
            ["limit"] = JsonSerializer.SerializeToElement("2"),
            ["offset"] = JsonSerializer.SerializeToElement("1")
        });

        var json = JsonSerializer.Serialize(result);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("limit").GetInt32());
        Assert.Equal(1, doc.RootElement.GetProperty("offset").GetInt32());
        Assert.Equal(2, doc.RootElement.GetProperty("count").GetInt32());
    }
}

public class AIArgumentsTests
{
    [Fact]
    public void Numeric_Strings_Parse_For_Every_Numeric_Type()
    {
        var args = new Microsoft.Extensions.AI.AIFunctionArguments
        {
            ["i"] = JsonSerializer.SerializeToElement("42"),
            ["l"] = JsonSerializer.SerializeToElement(" 9000000000 "),
            ["d"] = JsonSerializer.SerializeToElement("1.5"),
            ["b"] = JsonSerializer.SerializeToElement("true"),
            ["raw"] = "7",
            ["boxedLong"] = 12L
        };

        Assert.Equal(42, Internal.AIArguments.Get<int>(args, "i"));
        Assert.Equal(9000000000L, Internal.AIArguments.Get<long>(args, "l"));
        Assert.Equal(1.5, Internal.AIArguments.Get<double>(args, "d"));
        Assert.True(Internal.AIArguments.Get<bool>(args, "b"));
        Assert.Equal(7, Internal.AIArguments.Get<int>(args, "raw"));
        Assert.Equal(12, Internal.AIArguments.Get<int>(args, "boxedLong"));
    }

    [Fact]
    public void Unparseable_Values_Fall_Back_Instead_Of_Throwing()
    {
        var args = new Microsoft.Extensions.AI.AIFunctionArguments
        {
            ["text"] = JsonSerializer.SerializeToElement("fifty"),
            ["obj"] = JsonSerializer.SerializeToElement(new { a = 1 })
        };

        Assert.Equal(50, Internal.AIArguments.Get(args, "text", 50));
        Assert.Equal(50, Internal.AIArguments.Get(args, "obj", 50));
    }
}
