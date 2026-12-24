using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using DuckDB.NET.Data;

namespace Shiny.DocumentDb.DuckDb.Internal;

/// <summary>
/// Wraps <see cref="DuckDBConnection"/> so SQL using @param placeholders gets rewritten to
/// DuckDB's native $param syntax just before execution. The rest of the Shiny.DocumentDb
/// codebase hardcodes @id/@typeName, so the rewrite happens here rather than at every call site.
/// </summary>
internal sealed class DuckDbAtConnection : DbConnection
{
    readonly DuckDBConnection inner;

    public DuckDbAtConnection(string connectionString)
    {
        this.inner = new DuckDBConnection(connectionString);
    }

    /// <summary>The wrapped native connection — used by the provider's appender-based bulk copy path,
    /// which needs the real <see cref="DuckDBConnection"/> rather than this @param-rewriting wrapper.</summary>
    internal DuckDBConnection Inner => this.inner;

    public override string ConnectionString
    {
        get => this.inner.ConnectionString;
        set => this.inner.ConnectionString = value;
    }

    public override string Database => this.inner.Database;
    public override string DataSource => this.inner.DataSource;
    public override string ServerVersion => this.inner.ServerVersion;
    public override ConnectionState State => this.inner.State;

    public override void ChangeDatabase(string databaseName) => this.inner.ChangeDatabase(databaseName);
    public override void Close() => this.inner.Close();
    public override void Open() => this.inner.Open();
    public override Task OpenAsync(CancellationToken cancellationToken) => this.inner.OpenAsync(cancellationToken);

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        => this.inner.BeginTransaction(isolationLevel);

    protected override DbCommand CreateDbCommand() => new DuckDbAtCommand(this.inner.CreateCommand(), this);

    protected override void Dispose(bool disposing)
    {
        if (disposing)
            this.inner.Dispose();
        base.Dispose(disposing);
    }
}

internal sealed class DuckDbAtCommand : DbCommand
{
    readonly DuckDBCommand inner;
    readonly DuckDbAtConnection owner;
    string commandText = string.Empty;

    public DuckDbAtCommand(DuckDBCommand inner, DuckDbAtConnection owner)
    {
        this.inner = inner;
        this.owner = owner;
    }

    public override string CommandText
    {
        get => this.commandText;
        set => this.commandText = value ?? string.Empty;
    }

    public override int CommandTimeout
    {
        get => this.inner.CommandTimeout;
        set => this.inner.CommandTimeout = value;
    }

    public override CommandType CommandType
    {
        get => this.inner.CommandType;
        set => this.inner.CommandType = value;
    }

    public override bool DesignTimeVisible
    {
        get => this.inner.DesignTimeVisible;
        set => this.inner.DesignTimeVisible = value;
    }

    public override UpdateRowSource UpdatedRowSource
    {
        get => this.inner.UpdatedRowSource;
        set => this.inner.UpdatedRowSource = value;
    }

    protected override DbConnection? DbConnection
    {
        get => this.owner;
        set { /* fixed to owning connection */ }
    }

    protected override DbParameterCollection DbParameterCollection => this.inner.Parameters;

    protected override DbTransaction? DbTransaction
    {
        get => this.inner.Transaction;
        set => this.inner.Transaction = value as DuckDBTransaction;
    }

    protected override DbParameter CreateDbParameter() => this.inner.CreateParameter();

    public override void Cancel() => this.inner.Cancel();
    public override void Prepare() => this.inner.Prepare();

    public override int ExecuteNonQuery()
    {
        this.SyncToInner();
        return this.inner.ExecuteNonQuery();
    }

    public override object? ExecuteScalar()
    {
        this.SyncToInner();
        return this.inner.ExecuteScalar();
    }

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        this.SyncToInner();
        return this.inner.ExecuteReader(behavior);
    }

    void SyncToInner()
    {
        this.inner.CommandText = RewritePlaceholders(this.commandText);
        foreach (DbParameter p in this.inner.Parameters)
        {
            if (p.ParameterName.StartsWith('@'))
                p.ParameterName = p.ParameterName[1..];

            // DuckDB.NET has no native binding for DateTimeOffset — left as-is it is ToString()'d with the
            // current culture (e.g. "2026-06-12 9:34:12 PM +00:00"), which DuckDB cannot parse as a
            // TIMESTAMPTZ. Bind an invariant ISO-8601 UTC string instead and let DuckDB cast it.
            if (p.Value is DateTimeOffset dto)
                p.Value = dto.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "+00";
        }
    }

    // Turns each @name placeholder into $name, leaving alone anything that only looks like one inside a string
    // literal ('a@acme.com'), a quoted identifier or a comment.
    internal static string RewritePlaceholders(string sql)
    {
        var sb = new StringBuilder(sql.Length);
        var i = 0;
        while (i < sql.Length)
        {
            var end = SkipQuoted(sql, i);
            if (end > i)
            {
                sb.Append(sql, i, end - i);
                i = end;
            }
            else if (sql[i] == '@' && i + 1 < sql.Length && IsIdentifierStart(sql[i + 1]) && (i == 0 || !IsIdentifierPart(sql[i - 1])))
            {
                sb.Append('$');
                i++;
            }
            else
            {
                sb.Append(sql[i]);
                i++;
            }
        }
        return sb.ToString();
    }

    // The index just past the literal, quoted identifier or comment starting at `start`, or `start` itself when none
    // starts there. An unterminated one runs to the end of the text.
    static int SkipQuoted(string sql, int start)
    {
        var c = sql[start];
        var next = start + 1 < sql.Length ? sql[start + 1] : '\0';

        if (c == '-' && next == '-')
        {
            var eol = sql.IndexOf('\n', start);
            return eol < 0 ? sql.Length : eol;
        }
        if (c == '/' && next == '*')
        {
            var close = sql.IndexOf("*/", start + 2, StringComparison.Ordinal);
            return close < 0 ? sql.Length : close + 2;
        }
        if (c is '\'' or '"')
        {
            // A doubled quote is an escaped quote inside the literal, not its end.
            var i = start + 1;
            while (i < sql.Length)
            {
                if (sql[i] == c && i + 1 < sql.Length && sql[i + 1] == c)
                    i += 2;
                else if (sql[i] == c)
                    return i + 1;
                else
                    i++;
            }
            return sql.Length;
        }
        return start;
    }

    static bool IsIdentifierStart(char c) => char.IsAsciiLetter(c) || c == '_';
    static bool IsIdentifierPart(char c) => char.IsAsciiLetterOrDigit(c) || c == '_';

    protected override void Dispose(bool disposing)
    {
        if (disposing)
            this.inner.Dispose();
        base.Dispose(disposing);
    }
}
