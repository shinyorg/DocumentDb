using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Shiny.DocumentDb.Sqlite;

namespace Shiny.DocumentDb.Orleans.Tests;

/// <summary>The conformance suite on SQLite — no container, so the fastest provider to iterate on.</summary>
public class SqliteGrainStorageTests : GrainStorageTestsBase
{
    static readonly IServiceProvider EmptyServices = new ServiceCollection().BuildServiceProvider();

    protected override DocumentDbGrainStorage CreateStorage(bool deleteStateOnClear = true)
    {
        var options = new DocumentDbGrainStorageOptions
        {
            DeleteStateOnClear = deleteStateOnClear,
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source=grains_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"),
            TableName = "orleans_grains"
        };
        return new DocumentDbGrainStorage("sqlite", options, EmptyServices, NullLogger<DocumentDbGrainStorage>.Instance);
    }
}
