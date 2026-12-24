using System.Data.Common;
using System.Diagnostics;
using System.Text.Json;
using ShinyDocDbMyAdmin.Models;
using ShinyDocDbMyAdmin.Providers;

namespace ShinyDocDbMyAdmin.Services;

public sealed partial class DocumentAdminService
{
    /// <summary>Rows the console will materialise before it stops and says so.</summary>
    public const int SqlRowLimit = 1000;

    /// <summary>
    /// Runs a statement typed by the user and returns either a grid or an affected-row count.
    /// </summary>
    /// <remarks>
    /// This is the phpMyAdmin SQL tab: on a writable connection whatever you type is what runs. On a
    /// read-only connection there are two guards: <see cref="SqlReadOnlyGuard"/> refuses anything that is
    /// not a single statement free of write keywords, and what it lets through runs inside a transaction
    /// that is always rolled back - on SQLite with <c>PRAGMA query_only</c> on, on PostgreSQL and
    /// CockroachDB as a <c>READ ONLY</c> transaction - so a side effect the keyword check misses does not
    /// stick. The dialect is the target database's own, except that <c>@name</c> placeholders work
    /// everywhere because each provider's connection rewrites them.
    /// </remarks>
    public async Task<SqlResult> ExecuteSql(
        string profileId,
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(sql))
            throw new ArgumentException("Nothing to run.", nameof(sql));

        var connection = await this.Connect(profileId, ct);
        var readOnly = connection.Profile.ReadOnly;
        if (readOnly && !SqlReadOnlyGuard.IsReadOnly(sql))
            throw new InvalidOperationException(
                $"Connection '{connection.Profile.Name}' is read-only; only a single statement that reads (SELECT, WITH, SHOW, EXPLAIN, " +
                "DESCRIBE, or an informational PRAGMA) is allowed, and it may not contain a write keyword.");

        var stopwatch = Stopwatch.StartNew();
        var result = await connection.Execute(
            (db, token) => readOnly
                ? RunRolledBack(connection, db, sql, parameters, token)
                : Run(connection, db, null, sql, parameters, token),
            ct);

        stopwatch.Stop();

        // DDL invalidates the cached table list, and there is no cheap way to know whether it did.
        this.InvalidateSchema(profileId);

        return result with { Elapsed = stopwatch.Elapsed };
    }

    /// <summary>The read-only lane: the statement runs, and nothing it did is kept.</summary>
    static async Task<SqlResult> RunRolledBack(
        AdminConnection connection,
        DbConnection db,
        string sql,
        IReadOnlyDictionary<string, object?>? parameters,
        CancellationToken ct)
    {
        var kind = connection.Profile.Provider;
        var sqlite = kind is ProviderKind.Sqlite or ProviderKind.SqlCipher;

        // query_only outlives the statement on a pooled connection, so it is switched back off in the
        // finally below - with no token, because a cancelled reset would leave the pool read-only.
        if (sqlite)
            await NonQuery(db, null, "PRAGMA query_only = ON", ct);

        try
        {
            // Deferred on SQLite: Microsoft.Data.Sqlite otherwise opens with BEGIN IMMEDIATE, which takes
            // the write lock - refused under query_only, and by a Mode=ReadOnly file like the demo's.
            await using var tx = db is Microsoft.Data.Sqlite.SqliteConnection sqliteDb
                ? sqliteDb.BeginTransaction(deferred: true)
                : await db.BeginTransactionAsync(ct);
            try
            {
                if (kind is ProviderKind.PostgreSql or ProviderKind.CockroachDb)
                    await NonQuery(db, tx, "SET TRANSACTION READ ONLY", ct);

                return await Run(connection, db, tx, sql, parameters, ct);
            }
            finally
            {
                await tx.RollbackAsync(CancellationToken.None);
            }
        }
        finally
        {
            if (sqlite)
                await NonQuery(db, null, "PRAGMA query_only = OFF", CancellationToken.None);
        }
    }

    static async Task NonQuery(DbConnection db, DbTransaction? tx, string sql, CancellationToken ct)
    {
        await using var cmd = Ado.Command(db, sql);
        cmd.Transaction = tx;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    static async Task<SqlResult> Run(
        AdminConnection connection,
        DbConnection db,
        DbTransaction? tx,
        string sql,
        IReadOnlyDictionary<string, object?>? parameters,
        CancellationToken token)
    {
        await using var cmd = Ado.Command(db, sql.Trim());
        cmd.Transaction = tx;
        foreach (var (name, value) in parameters ?? new Dictionary<string, object?>())
            Ado.Bind(cmd, name.StartsWith('@') ? name : "@" + name, connection.Provider.NormalizeParameterValue(value));

        await using var reader = await cmd.ExecuteReaderAsync(token);

        if (reader.FieldCount == 0)
            return new SqlResult([], [], reader.RecordsAffected, TimeSpan.Zero, false);

        var columns = new List<string>(reader.FieldCount);
        for (var i = 0; i < reader.FieldCount; i++)
            columns.Add(reader.GetName(i));

        var rows = new List<IReadOnlyList<string?>>();
        var truncated = false;
        while (await reader.ReadAsync(token))
        {
            if (rows.Count >= SqlRowLimit)
            {
                truncated = true;
                break;
            }

            var row = new string?[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
                row[i] = Ado.Stringify(reader.IsDBNull(i) ? null : reader.GetValue(i));

            rows.Add(row);
        }

        return new SqlResult(columns, rows, reader.RecordsAffected, TimeSpan.Zero, truncated);
    }

    /// <summary>
    /// Parses the console's parameter box - a JSON object - into bound values, so a statement can use
    /// <c>@name</c> placeholders instead of hand-quoting literals. JSON keeps the types honest:
    /// <c>{"min": 450}</c> binds a number, <c>{"min": "450"}</c> binds text, and on SQLite that is the
    /// difference between a numeric and a lexical comparison.
    /// </summary>
    public static IReadOnlyDictionary<string, object?> ParseParameters(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
            return new Dictionary<string, object?>();

        using var document = JsonDocument.Parse(json);
        if (document.RootElement.ValueKind != JsonValueKind.Object)
            throw new JsonException("Parameters must be a JSON object, e.g. {\"status\": \"Shipped\"}.");

        var result = new Dictionary<string, object?>();
        foreach (var property in document.RootElement.EnumerateObject())
        {
            result[property.Name] = property.Value.ValueKind switch
            {
                JsonValueKind.String => property.Value.GetString(),
                JsonValueKind.Number => property.Value.TryGetInt64(out var l) ? l : property.Value.GetDouble(),
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                JsonValueKind.Null => null,
                // Arrays and objects have no single bindable ADO.NET representation; pass the raw JSON
                // text so a statement can still hand it to a json function.
                _ => property.Value.GetRawText()
            };
        }

        return result;
    }
}
