using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests
{
    public class PgDropIndexDoc
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public int Age { get; set; }
    }

    public class PgListIndexDoc
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
    }

    /// <summary>PostgreSQL-family index catalog and JSON path cases (CockroachDB inherits the SQL).</summary>
    public abstract class PostgreSqlFamilyDialectTestsBase(IDatabaseFixture fixture)
    {
        static readonly JsonSerializerOptions options = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            TypeInfoResolver = new DefaultJsonTypeInfoResolver()
        };

        // Types no other test indexes: PostgreSQL index names are unique per schema, not per table, and the JSON index
        // name is built from the type and path alone.
        static JsonTypeInfo<T> Info<T>() => (JsonTypeInfo<T>)options.GetTypeInfo(typeof(T));

        DocumentStore NewStore(string tableName) => new(new DocumentStoreOptions
        {
            DatabaseProvider = fixture.CreateProvider(),
            TableName = tableName,
            JsonSerializerOptions = options
        });

        async Task<List<string>> JsonIndexes(string tableName)
        {
            var provider = fixture.CreateProvider();
            await using var conn = provider.CreateConnection();
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"SELECT indexname FROM pg_indexes WHERE tablename = '{tableName}' AND indexname LIKE 'idx\\_json\\_%'";
            var names = new List<string>();
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                names.Add(reader.GetString(0));
            return names;
        }

        [Fact]
        public async Task DropAllIndexes_OnMixedCaseTable_DropsThem()
        {
            var table = $"MixedCase{Guid.NewGuid():N}";
            using var store = this.NewStore(table);
            await store.Insert(new PgDropIndexDoc { Id = "d1", Name = "A", Age = 1 }, Info<PgDropIndexDoc>());
            await store.CreateIndexAsync<PgDropIndexDoc>(d => d.Name, Info<PgDropIndexDoc>());
            await store.CreateIndexAsync<PgDropIndexDoc>(d => d.Age, Info<PgDropIndexDoc>());
            Assert.Equal(2, (await this.JsonIndexes(table)).Count);

            await store.DropAllIndexesAsync<PgDropIndexDoc>();

            Assert.Empty(await this.JsonIndexes(table));
        }

        [Fact]
        public async Task ListAllIndexes_OnMixedCaseTable_FindsThem()
        {
            var table = $"MixedCase{Guid.NewGuid():N}";
            using var store = this.NewStore(table);
            await store.Insert(new PgListIndexDoc { Id = "l1", Name = "A" }, Info<PgListIndexDoc>());
            await store.CreateIndexAsync<PgListIndexDoc>(d => d.Name, Info<PgListIndexDoc>());

            var provider = fixture.CreateProvider();
            await using var conn = provider.CreateConnection();
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = provider.BuildListAllIndexesSql(table)!;
            var names = new List<string>();
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                names.Add(reader.GetString(0));

            Assert.Contains(names, n => n.StartsWith("idx_json_", StringComparison.OrdinalIgnoreCase));
        }
    }
}

namespace Shiny.DocumentDb.Tests.PostgreSql
{
    [Collection("PostgreSQL")]
    public class ProviderDialectEdgeCaseTests(PostgreSqlDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db);

    [Collection("PostgreSQL")]
    public class ProviderIndexNamingTests(PostgreSqlDatabaseFixture db) : ProviderIndexNamingTestsBase<PostgreSqlDatabaseFixture>(db);

    [Collection("PostgreSQL")]
    public class PostgreSqlFamilyDialectTests(PostgreSqlDatabaseFixture db) : PostgreSqlFamilyDialectTestsBase(db);
}

namespace Shiny.DocumentDb.Tests.CockroachDb
{
    [Collection("CockroachDB")]
    public class ProviderDialectEdgeCaseTests(CockroachDbDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db);

    [Collection("CockroachDB")]
    public class ProviderIndexNamingTests(CockroachDbDatabaseFixture db) : ProviderIndexNamingTestsBase<CockroachDbDatabaseFixture>(db);

    [Collection("CockroachDB")]
    public class PostgreSqlFamilyDialectTests(CockroachDbDatabaseFixture db) : PostgreSqlFamilyDialectTestsBase(db);
}

namespace Shiny.DocumentDb.Tests.MySql
{
    [Collection("MySQL")]
    public class ProviderDialectEdgeCaseTests(MySqlDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db);

    [Collection("MySQL")]
    public class ProviderIndexNamingTests(MySqlDatabaseFixture db) : ProviderIndexNamingTestsBase<MySqlDatabaseFixture>(db);
}

namespace Shiny.DocumentDb.Tests.MariaDb
{
    [Collection("MariaDB")]
    public class ProviderDialectEdgeCaseTests(MariaDbDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db)
    {
        protected override bool SupportsElementPredicates => false;
    }

    [Collection("MariaDB")]
    public class ProviderIndexNamingTests(MariaDbDatabaseFixture db) : ProviderIndexNamingTestsBase<MariaDbDatabaseFixture>(db);
}

namespace Shiny.DocumentDb.Tests.SqlServer
{
    [Collection("MSSQL")]
    public class ProviderDialectEdgeCaseTests(MsSqlDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db);

    [Collection("MSSQL")]
    public class ProviderIndexNamingTests(MsSqlDatabaseFixture db) : ProviderIndexNamingTestsBase<MsSqlDatabaseFixture>(db);
}

namespace Shiny.DocumentDb.Tests.Oracle
{
    [Collection("Oracle")]
    public class ProviderDialectEdgeCaseTests(OracleDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db)
    {
        protected override bool SupportsLongStringQueries => false;
    }

    [Collection("Oracle")]
    public class ProviderIndexNamingTests(OracleDatabaseFixture db) : ProviderIndexNamingTestsBase<OracleDatabaseFixture>(db);
}

namespace Shiny.DocumentDb.Tests.Sqlite
{
    [Collection("SQLite")]
    public class ProviderDialectEdgeCaseTests(SqliteDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db);
}

namespace Shiny.DocumentDb.Tests.DuckDb
{
    [Collection("DuckDB")]
    public class ProviderDialectEdgeCaseTests(DuckDbDatabaseFixture db) : ProviderDialectEdgeCaseTestsBase(db);
}
