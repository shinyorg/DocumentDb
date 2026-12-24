using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Shiny.DocumentDb;
using Shiny.DocumentDb.Sqlite;
using ShinyDocDbMyAdmin.Models;
using ShinyDocDbMyAdmin.Providers;
using ShinyDocDbMyAdmin.Services;

namespace ShinyDocDbMyAdmin.Tests;

/// <summary>
/// The admin layer's own defences: JSON paths that reach SQL, the read-only SQL console, the connection
/// cache, and bulk import - each against a real SQLite file.
/// </summary>
public sealed class AdminHardeningTests : IAsyncLifetime
{
    const string Table = "documents";
    const string TypeName = "Order";

    string directory = "";
    string databasePath = "";
    string writableId = "";
    string readOnlyId = "";
    ProfileStore profiles = null!;
    ConnectionManager connections = null!;
    DocumentAdminService admin = null!;
    DemoMode demo = null!;

    static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        this.directory = Path.Combine(Path.GetTempPath(), $"docdbharden_{Guid.NewGuid():N}");
        Directory.CreateDirectory(this.directory);
        this.databasePath = Path.Combine(this.directory, "store.db");

        using (var store = new DocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source={this.databasePath}"),
            TableName = Table
        }))
        {
            var orders = store.Collection(TypeName);
            await orders.Insert(new JsonObject { ["id"] = "o1", ["status"] = "Shipped", ["customer"] = new JsonObject { ["name"] = "bob" } });
            await orders.Insert(new JsonObject { ["id"] = "o2", ["status"] = "Pending", ["customer"] = new JsonObject { ["name"] = "alice" } });
        }

        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ShinyDocDbMyAdmin:DataDirectory"] = Path.Combine(this.directory, "admin"),
                ["ShinyDocDbMyAdmin:SecretKey"] = "test-key"
            })
            .Build();

        var paths = new AppPaths(configuration);
        var protector = new SecretProtector(configuration, paths, NullLogger<SecretProtector>.Instance);
        var provided = new ProvidedConnections(configuration, NullLogger<ProvidedConnections>.Instance);
        var providedAi = new ProvidedAiSettings(configuration, NullLogger<ProvidedAiSettings>.Instance);
        this.demo = new DemoMode(configuration, NullLogger<DemoMode>.Instance);
        this.profiles = new ProfileStore(paths, protector, provided, providedAi, this.demo);

        this.writableId = await this.AddProfile("writable", $"Data Source={this.databasePath}", readOnly: false);
        this.readOnlyId = await this.AddProfile("readonly", $"Data Source={this.databasePath}", readOnly: true);

        this.connections = new ConnectionManager(this.profiles, NullLogger<ConnectionManager>.Instance);
        this.admin = new DocumentAdminService(this.connections, NullLogger<DocumentAdminService>.Instance);
    }

    async Task<string> AddProfile(string name, string connectionString, bool readOnly)
    {
        var profile = new ConnectionProfile { Name = name, Provider = ProviderKind.Sqlite, ReadOnly = readOnly };
        await this.profiles.Save(profile, connectionString, null, Ct);
        return profile.Id;
    }

    public ValueTask DisposeAsync()
    {
        this.connections?.Dispose();
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(this.directory))
        {
            try { Directory.Delete(this.directory, recursive: true); }
            catch (IOException) { /* a driver still holding the file is not a test failure */ }
        }

        return ValueTask.CompletedTask;
    }

    Task<DocumentPage> Browse(BrowseQuery query) => this.admin.Browse(this.writableId, Table, TypeName, query);

    // ── JSON paths ──────────────────────────────────────────────────────

    public static TheoryData<string> MaliciousPaths =>
    [
        "status') = 'x' OR ('1'='1",
        "status'); DROP TABLE documents; --",
        "status\\",
        "status\"",
        "status[0]",
        "status;",
        "status name",
        "status..name",
        ".status",
        "",
        "statusʼ", // U+02BC, a "letter" that some code pages best-fit to an apostrophe
        new string('a', JsonPathGuard.MaxLength + 1)
    ];

    [Theory]
    [MemberData(nameof(MaliciousPaths))]
    public void TheGuard_RefusesAnythingButPlainDottedPaths(string path)
        => Assert.False(JsonPathGuard.IsSafe(path));

    [Theory]
    [InlineData("status")]
    [InlineData("customer.name")]
    [InlineData("a_b.c-d.$e1")]
    [InlineData("123")]
    public void TheGuard_AcceptsPlainDottedPaths(string path)
        => Assert.True(JsonPathGuard.IsSafe(path));

    [Theory]
    [MemberData(nameof(MaliciousPaths))]
    public async Task Browse_RefusesAMaliciousFilterPath(string path)
    {
        // Every operator, because they reach three different provider builders.
        foreach (var op in Enum.GetValues<FilterOperator>())
        {
            await Assert.ThrowsAnyAsync<ArgumentException>(() => this.Browse(new BrowseQuery
            {
                Filters = [new BrowseFilter(path.Length == 0 ? " x" : path, op, "5")]
            }));
        }
    }

    [Theory]
    [MemberData(nameof(MaliciousPaths))]
    public async Task Browse_RefusesAMaliciousSortOrSearchPath(string path)
    {
        var usable = path.Length == 0 ? " x" : path;

        await Assert.ThrowsAnyAsync<ArgumentException>(() => this.Browse(new BrowseQuery { Sort = new BrowseSort(usable, false, false) }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => this.Browse(new BrowseQuery { Search = "bob", SearchPaths = ["Id", usable] }));
    }

    [Fact]
    public async Task Browse_StillWorksForEnvelopeColumnsAndNestedPaths()
    {
        var page = await this.Browse(new BrowseQuery
        {
            Filters = [new BrowseFilter("customer.name", FilterOperator.Equals, "bob")],
            Sort = new BrowseSort("id", false, false)
        });

        Assert.Equal("o1", Assert.Single(page.Rows).Id);
    }

    [Fact]
    public async Task InferredKeysThatAreNotPlainPaths_AreNeverOfferedToAQuery()
    {
        using (var store = new DocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source={this.databasePath}"),
            TableName = Table
        }))
        {
            await store.Collection(TypeName).Insert(new JsonObject
            {
                ["id"] = "evil",
                ["x') IS NOT NULL OR ('1'='1"] = "payload",
                ["status"] = "Shipped"
            }, Ct);
        }

        var schema = await this.admin.InferSchema(this.writableId, Table, TypeName, ct: Ct);

        // Still described - it is in the data - but never handed to SQL.
        var field = Assert.Single(schema.Fields, f => f.Path.Contains('\''));
        Assert.False(field.IsQueryable);
        Assert.DoesNotContain(field.Path, DocumentAdminService.SearchableColumns(schema));
        Assert.DoesNotContain(field.Path, DocumentAdminService.DefaultColumns(schema));

        // The quick search built from the schema runs rather than throwing or injecting.
        var page = await this.Browse(new BrowseQuery { Search = "payload", SearchPaths = DocumentAdminService.SearchableColumns(schema) });
        Assert.Empty(page.Rows);
    }

    [Fact]
    public async Task CreateIndex_RefusesAMaliciousPath()
        => await Assert.ThrowsAnyAsync<ArgumentException>(
            () => this.admin.CreateIndex(this.writableId, Table, TypeName, "status'); DROP TABLE documents; --", Ct));

    // ── Read-only SQL ───────────────────────────────────────────────────

    [Theory]
    [InlineData("SELECT * FROM documents")]
    [InlineData("  select Id from documents where Data like '%delete%';  ")]
    [InlineData("WITH t AS (SELECT 1 AS n) SELECT n FROM t")]
    [InlineData("SELECT 'it''s; DROP TABLE x' AS s")]
    [InlineData("SELECT \"update\" FROM t -- update everything\n")]
    [InlineData("SELECT 1 /* delete */")]
    [InlineData("EXPLAIN QUERY PLAN SELECT * FROM documents")]
    [InlineData("PRAGMA table_info(documents)")]
    [InlineData("PRAGMA user_version")]
    [InlineData("SHOW TABLES")]
    public void TheSqlGuard_AllowsReads(string sql) => Assert.True(SqlReadOnlyGuard.IsReadOnly(sql));

    [Theory]
    [InlineData("DELETE FROM documents")]
    [InlineData("WITH x AS (SELECT 1) DELETE FROM documents")]
    [InlineData("WITH d AS (DELETE FROM documents RETURNING *) SELECT * FROM d")]
    [InlineData("EXPLAIN ANALYZE DELETE FROM documents")]
    [InlineData("SELECT * INTO backup FROM documents")]
    [InlineData("SELECT * FROM documents FOR UPDATE")]
    [InlineData("PRAGMA user_version = 1")]
    [InlineData("PRAGMA user_version(1)")]
    [InlineData("PRAGMA journal_mode(DELETE)")]
    [InlineData("PRAGMA wal_checkpoint")]
    [InlineData("PRAGMA main.optimize")]
    [InlineData("SELECT 1; DELETE FROM documents")]
    [InlineData("SELECT 1 DELETE FROM documents")] // T-SQL batches need no semicolon
    [InlineData("SELECT load_extension('evil')")]
    [InlineData("SELECT nextval('seq')")]
    [InlineData("SELECT 'a\\'; DELETE FROM documents; -- '")] // backslash: an escape to MySQL, not to PostgreSQL
    [InlineData("SELECT 1 # '\n;DELETE FROM documents;# '")] // '#': a comment to MySQL, an operator to PostgreSQL
    [InlineData("SELECT 1--1;DELETE FROM documents")] // MySQL only treats '-- ' as a comment
    [InlineData("SELECT 1 /*! ; DELETE FROM documents */")] // MySQL runs these
    [InlineData("SELECT 1 /* /* */ ' */ ; DELETE FROM documents; -- '")] // PostgreSQL nests comments
    [InlineData("SELECT $$;DELETE FROM documents;$$")]
    [InlineData("SELECT q'[x'; DELETE FROM documents; --]' FROM dual")]
    [InlineData("SELECT 'unterminated")]
    [InlineData("ATTACH DATABASE 'x.db' AS x")]
    [InlineData("VACUUM")]
    [InlineData("")]
    public void TheSqlGuard_RefusesWrites(string sql) => Assert.False(SqlReadOnlyGuard.IsReadOnly(sql));

    [Theory]
    [InlineData("WITH x AS (SELECT 1) DELETE FROM documents")]
    [InlineData("PRAGMA user_version = 1")]
    [InlineData("SELECT 1; DELETE FROM documents")]
    public async Task AReadOnlyConnection_RefusesAWriteDressedAsARead(string sql)
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() => this.admin.ExecuteSql(this.readOnlyId, sql, ct: Ct));

        var count = await this.admin.ExecuteSql(this.writableId, "SELECT COUNT(*) FROM documents", ct: Ct);
        Assert.Equal("2", count.Rows[0][0]);
    }

    [Fact]
    public async Task AReadOnlyConnection_RunsReads_AndLeavesThePooledConnectionWritable()
    {
        var result = await this.admin.ExecuteSql(this.readOnlyId, "SELECT Id FROM documents ORDER BY Id", ct: Ct);
        Assert.Equal(["o1", "o2"], result.Rows.Select(r => r[0]));

        // Same connection string, so the same pool: query_only must not have leaked onto it.
        await this.admin.ExecuteSql(this.writableId, "PRAGMA user_version = 7", ct: Ct);
        var version = await this.admin.ExecuteSql(this.readOnlyId, "PRAGMA user_version", ct: Ct);
        Assert.Equal("7", version.Rows[0][0]);
    }

    [Fact]
    public async Task AReadOnlyConnection_WillNotExplainASecondStatement()
        => await Assert.ThrowsAsync<InvalidOperationException>(
            () => this.admin.Explain(this.readOnlyId, "SELECT 1; DELETE FROM documents", ct: Ct));

    [Fact]
    public async Task TheDemoConnectionString_OpensTheSampleReadOnly()
    {
        var demoPath = Path.Combine(this.directory, "demo", DemoMode.DatabaseFileName);
        DemoDatabaseBuilder.EnsureCreated(demoPath, NullLogger.Instance);

        Assert.Contains("Mode=ReadOnly", DemoMode.ConnectionStringFor(demoPath));

        // Flagged writable on purpose: the file itself must refuse, beneath the profile flag.
        var id = await this.AddProfile("demo", DemoMode.ConnectionStringFor(demoPath), readOnly: false);

        var tables = await this.admin.ExecuteSql(id, "SELECT COUNT(*) FROM sqlite_master", ct: Ct);
        Assert.NotEqual("0", tables.Rows[0][0]);

        await Assert.ThrowsAsync<SqliteException>(() => this.admin.ExecuteSql(id, "PRAGMA user_version = 3", ct: Ct));

        // And as the demo actually publishes it - read-only flag on top - reads still go through the
        // rolled-back transaction without needing the write lock.
        var readOnly = await this.AddProfile("demo-ro", DemoMode.ConnectionStringFor(demoPath), readOnly: true);
        var again = await this.admin.ExecuteSql(readOnly, "SELECT COUNT(*) FROM sqlite_master", ct: Ct);
        Assert.Equal(tables.Rows[0][0], again.Rows[0][0]);
    }

    // ── The connection cache ────────────────────────────────────────────

    [Fact]
    public async Task FlippingReadOnly_RebuildsTheCachedConnection()
    {
        var before = await this.connections.Open(this.writableId, Ct);
        Assert.False(before.Profile.ReadOnly);

        var profile = (await this.profiles.Get(this.writableId, Ct))!;
        profile.ReadOnly = true;
        await this.profiles.Save(profile, this.profiles.RevealConnectionString(profile), null, Ct);

        var after = await this.connections.Open(this.writableId, Ct);
        Assert.NotSame(before, after);
        Assert.True(after.Profile.ReadOnly);
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => this.admin.ExecuteSql(this.writableId, "DELETE FROM documents", ct: Ct));
    }

    [Fact]
    public async Task EvictingWhileAnOperationRuns_DoesNotBreakIt()
    {
        var connection = await this.connections.Open(this.writableId, Ct);
        var started = new TaskCompletionSource();
        var release = new TaskCompletionSource();

        var running = connection.Execute(async (_, _) =>
        {
            started.SetResult();
            await release.Task;
            return 1;
        }, Ct);

        // A second caller queued behind the gate, as a browse would be.
        var queued = connection.Execute((_, _) => Task.FromResult(2), Ct);

        await started.Task;
        this.connections.Evict(this.writableId);
        release.SetResult();

        Assert.Equal(1, await running);
        Assert.Equal(2, await queued);
        Assert.NotSame(connection, await this.connections.Open(this.writableId, Ct));
    }

    // ── Import ──────────────────────────────────────────────────────────

    ImportExportService Transfers() => new(this.admin, this.demo, NullLogger<ImportExportService>.Instance);

    Task<ImportResult> Import(string content, ImportMode mode, string typeName = "Imported")
        => this.Transfers().Import(this.writableId, Table, typeName, new MemoryStream(Encoding.UTF8.GetBytes(content)), mode, Ct);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AModeratelyLargeFile_StreamsInBatches(bool array)
    {
        const int count = 5_000;
        var docs = Enumerable.Range(0, count)
            .Select(i => new JsonObject { ["id"] = $"d{i}", ["n"] = i, ["text"] = new string('x', 200) }.ToJsonString());
        var content = array ? "\uFEFF  \n[" + string.Join(",\n", docs) + "]" : string.Join("\n", docs);

        var result = await this.Import(content, ImportMode.Insert);

        Assert.Empty(result.Errors);
        Assert.Equal(count, result.Read);
        Assert.Equal(count, result.Written);
        var total = await this.admin.ExecuteSql(this.writableId, "SELECT COUNT(*) FROM documents WHERE TypeName = 'Imported'", ct: Ct);
        Assert.Equal(count.ToString(), total.Rows[0][0]);
    }

    [Fact]
    public async Task AnEnvelopeExport_RoundTripsItsTimestamps()
    {
        var created = new DateTimeOffset(2020, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var updated = new DateTimeOffset(2021, 6, 7, 8, 9, 10, TimeSpan.Zero);
        var envelope = new JsonObject
        {
            ["id"] = "e1",
            ["typeName"] = "Imported",
            ["createdAt"] = created.ToString("O"),
            ["updatedAt"] = updated.ToString("O"),
            ["data"] = new JsonObject { ["id"] = "e1", ["name"] = "kept" }
        };

        foreach (var mode in new[] { ImportMode.Insert, ImportMode.Replace })
        {
            var result = await this.Import("[" + envelope.ToJsonString() + "]", mode);
            Assert.Equal(1, result.Written);

            var row = await this.admin.GetDocument(this.writableId, Table, "Imported", "e1", Ct);
            Assert.NotNull(row);
            Assert.Equal(created, row.CreatedAt);
            Assert.Equal(updated, row.UpdatedAt);
            Assert.Equal("kept", JsonNode.Parse(row.Json)!["name"]!.GetValue<string>());
        }
    }

    [Fact]
    public async Task APlainDocumentWithDataAndTypeNameFields_IsNotMistakenForAnEnvelope()
    {
        var doc = new JsonObject
        {
            ["id"] = "p1",
            ["typeName"] = "Invoice",
            ["data"] = new JsonObject { ["amount"] = 5 },
            ["customer"] = "carol"
        };

        await this.Import(doc.ToJsonString(), ImportMode.Insert);

        var row = await this.admin.GetDocument(this.writableId, Table, "Imported", "p1", Ct);
        var body = JsonNode.Parse(row!.Json)!;
        Assert.Equal("carol", body["customer"]!.GetValue<string>());
        Assert.Equal(5, body["data"]!["amount"]!.GetValue<int>());
    }

    [Fact]
    public async Task SkipExisting_CountsWhatItWroteAndKeepsExistingTimestamps()
    {
        var old = new DateTimeOffset(2019, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await this.Import(new JsonObject { ["id"] = "s1", ["v"] = 1 }.ToJsonString(), ImportMode.Insert);
        var before = await this.admin.GetDocument(this.writableId, Table, "Imported", "s1", Ct);

        var envelopes = string.Join("\n",
            new JsonObject { ["id"] = "s1", ["typeName"] = "Imported", ["createdAt"] = old.ToString("O"), ["updatedAt"] = old.ToString("O"), ["data"] = new JsonObject { ["v"] = 2 } }.ToJsonString(),
            new JsonObject { ["id"] = "s2", ["typeName"] = "Imported", ["createdAt"] = old.ToString("O"), ["updatedAt"] = old.ToString("O"), ["data"] = new JsonObject { ["v"] = 3 } }.ToJsonString());

        var result = await this.Import(envelopes, ImportMode.SkipExisting);

        Assert.Equal(2, result.Read);
        Assert.Equal(1, result.Written);
        Assert.Equal(1, result.Skipped);

        var kept = await this.admin.GetDocument(this.writableId, Table, "Imported", "s1", Ct);
        Assert.Equal(before!.CreatedAt, kept!.CreatedAt);
        Assert.Equal(1, JsonNode.Parse(kept.Json)!["v"]!.GetValue<int>());

        var added = await this.admin.GetDocument(this.writableId, Table, "Imported", "s2", Ct);
        Assert.Equal(old, added!.CreatedAt);
    }

    [Fact]
    public async Task Replace_NeverReportsMoreWrittenThanRead()
    {
        var docs = string.Join("\n", Enumerable.Range(0, 3).Select(i => new JsonObject { ["id"] = $"r{i}", ["v"] = i }.ToJsonString()));
        await this.Import(docs, ImportMode.Insert);

        var result = await this.Import(docs, ImportMode.Replace);

        Assert.Equal(3, result.Read);
        Assert.Equal(3, result.Written);
        Assert.Equal(0, result.Skipped);
    }

    [Fact]
    public async Task AFileThatBreaksPartWay_ReportsWhereAndKeepsWhatWasWritten()
    {
        var good = Enumerable.Range(0, 250).Select(i => new JsonObject { ["id"] = $"m{i}" }.ToJsonString());
        var content = string.Join("\n", good) + "\n{not json";

        var result = await this.Import(content, ImportMode.Insert);

        // The first full batch landed before the fault; the partial one behind it never reached a write.
        Assert.Equal(200, result.Written);
        Assert.Contains(result.Errors, e => e.Contains("not valid JSON"));
    }
}
