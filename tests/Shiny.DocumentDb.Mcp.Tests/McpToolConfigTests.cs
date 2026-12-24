using Shiny.DocumentDb.Extensions.AI;
using ShinyDocDbMcp;
using Xunit;

namespace Shiny.DocumentDb.Mcp.Tests;

/// <summary>
/// How the <c>shiny-documentdb-mcp</c> command line and config file combine into an exposure — in particular
/// that nothing becomes writable without both locks, and that the command line narrows rather than rewrites.
/// </summary>
public class McpToolConfigTests : IDisposable
{
    readonly string configPath = Path.Combine(Path.GetTempPath(), $"mcpconfig_{Guid.NewGuid():N}.json");

    public void Dispose()
    {
        if (File.Exists(this.configPath))
            File.Delete(this.configPath);
    }

    static readonly string[] Connection = ["--provider", "Sqlite", "--connection", "Data Source=x.db"];

    string WriteConfig(string json)
    {
        File.WriteAllText(this.configPath, json);
        return this.configPath;
    }

    [Fact]
    public void Types_Narrows_The_Config_File_Keeping_Scopes_And_Fields()
    {
        var path = this.WriteConfig("""
        {
          "collections": [
            { "name": "Customer", "where": "region == 'west'", "fields": [ { "path": "name", "type": "string" } ] },
            { "name": "Order" }
          ]
        }
        """);

        var config = McpToolConfig.Parse([.. Connection, "--config", path, "--types", "customer,Invoice"]);

        Assert.Equal(["Customer", "Invoice"], config.Collections.Select(c => c.Name));
        var customer = config.Collections[0];
        Assert.Equal("region == 'west'", customer.Where);
        Assert.Single(customer.Fields);
    }

    [Fact]
    public void Command_Line_Table_And_Page_Size_Win_Over_The_Config_File()
    {
        var path = this.WriteConfig("""{ "table": "from_file", "maxPageSize": 10 }""");

        var config = McpToolConfig.Parse([.. Connection, "--config", path, "--table", "from_cli", "--max-page-size", "25"]);

        Assert.Equal("from_cli", config.Table);
        Assert.Equal(25, config.MaxPageSize);
    }

    [Fact]
    public void Config_File_Table_And_Page_Size_Apply_When_The_Command_Line_Is_Silent()
    {
        var path = this.WriteConfig("""{ "table": "from_file", "maxPageSize": 10 }""");

        var config = McpToolConfig.Parse([.. Connection, "--config", path]);

        Assert.Equal("from_file", config.Table);
        Assert.Equal(10, config.MaxPageSize);
    }

    [Fact]
    public void Allow_Writes_Alone_Leaves_Every_Collection_Read_Only()
    {
        var config = McpToolConfig.Parse([.. Connection, "--allow-writes", "--types", "Customer"]);

        // A discovered (undeclared) collection and an undeclared --types name both stay read-only.
        Assert.Equal(DocumentAICapabilities.ReadOnly, config.CapabilitiesFor(null));
        Assert.Equal(DocumentAICapabilities.ReadOnly, config.CapabilitiesFor(config.Collections[0]));
    }

    [Fact]
    public void A_Collection_Gets_Exactly_The_Writes_It_Opts_Into()
    {
        var path = this.WriteConfig("""
        {
          "collections": [
            { "name": "Customer", "writes": ["insert", "update"] },
            { "name": "Scoped", "where": "region == 'west'", "writes": ["insert", "update", "delete"] }
          ]
        }
        """);

        var config = McpToolConfig.Parse([.. Connection, "--config", path, "--allow-writes"]);

        var customer = config.CapabilitiesFor(config.Collections[0]);
        Assert.True(customer.HasFlag(DocumentAICapabilities.Insert));
        Assert.True(customer.HasFlag(DocumentAICapabilities.Update));
        Assert.False(customer.HasFlag(DocumentAICapabilities.Delete));

        // A scope filter keeps a collection read-only, opt-in or not.
        Assert.Equal(DocumentAICapabilities.ReadOnly, config.CapabilitiesFor(config.Collections[1]));
    }

    [Fact]
    public void Opt_In_Without_Allow_Writes_Is_Still_Read_Only()
    {
        var config = McpToolConfig.Parse([.. Connection, "--writable", "Customer"]);

        Assert.Equal(DocumentAICapabilities.ReadOnly, config.CapabilitiesFor(config.Collections[0]));
    }

    [Fact]
    public void Writable_Opts_A_Collection_Into_All_Writes()
    {
        var config = McpToolConfig.Parse([.. Connection, "--allow-writes", "--writable", "Customer"]);

        Assert.Equal(DocumentAICapabilities.All, config.CapabilitiesFor(config.Collections.Single()));
    }

    [Fact]
    public void Unknown_Write_Kind_Is_A_Usage_Error()
    {
        var path = this.WriteConfig("""{ "collections": [ { "name": "Customer", "writes": ["truncate"] } ] }""");
        var config = McpToolConfig.Parse([.. Connection, "--config", path, "--allow-writes"]);

        Assert.ThrowsAny<Exception>(() => config.CapabilitiesFor(config.Collections[0]));
    }
}
