using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Oracle.ManagedDataAccess.Client;

namespace Shiny.DocumentDb.Oracle.Internal;

/// <summary>
/// Delegating command that translates the core's provider-agnostic SQL into Oracle dialect at
/// execution time: rewrites @name placeholders to :name, strips trailing semicolons (illegal in
/// plain SQL through ODP.NET, but kept for PL/SQL blocks), removes the MSSQL-style
/// "ORDER BY (SELECT NULL)" pagination idiom (Oracle's OFFSET/FETCH needs no ORDER BY), and
/// appends FROM DUAL to FROM-less SELECT CASE expressions. Parameters are bound by name
/// (ODP.NET defaults to positional) with the @ prefix stripped, and large strings are bound
/// as CLOB to clear the VARCHAR2 bind size limit.
/// </summary>
sealed class OracleDialectCommand(OracleCommand inner) : DbCommand
{
    string rawCommandText = "";

    [AllowNull]
    public override string CommandText
    {
        get => rawCommandText;
        set
        {
            rawCommandText = value ?? "";
            inner.CommandText = Rewrite(rawCommandText);
        }
    }

    public override int CommandTimeout
    {
        get => inner.CommandTimeout;
        set => inner.CommandTimeout = value;
    }

    public override CommandType CommandType
    {
        get => inner.CommandType;
        set => inner.CommandType = value;
    }

    public override bool DesignTimeVisible
    {
        get => inner.DesignTimeVisible;
        set => inner.DesignTimeVisible = value;
    }

    public override UpdateRowSource UpdatedRowSource
    {
        get => inner.UpdatedRowSource;
        set => inner.UpdatedRowSource = value;
    }

    protected override DbConnection? DbConnection
    {
        get => inner.Connection;
        set => inner.Connection = value switch
        {
            null => null,
            OracleDialectConnection wrapped => wrapped.Inner,
            OracleConnection oracle => oracle,
            _ => throw new ArgumentException($"Expected an Oracle connection, got {value.GetType()}.")
        };
    }

    protected override DbTransaction? DbTransaction
    {
        get => inner.Transaction;
        set => inner.Transaction = (OracleTransaction?)value;
    }

    protected override DbParameterCollection DbParameterCollection => inner.Parameters;

    protected override DbParameter CreateDbParameter() => inner.CreateParameter();

    public override void Cancel() => inner.Cancel();

    public override void Prepare()
    {
        this.PrepareExecution();
        inner.Prepare();
    }

    public override int ExecuteNonQuery()
    {
        this.PrepareExecution();
        return inner.ExecuteNonQuery();
    }

    public override object? ExecuteScalar()
    {
        this.PrepareExecution();
        return inner.ExecuteScalar();
    }

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        this.PrepareExecution();
        return inner.ExecuteReader(behavior);
    }

    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
    {
        this.PrepareExecution();
        return inner.ExecuteNonQueryAsync(cancellationToken);
    }

    public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        this.PrepareExecution();
        return inner.ExecuteScalarAsync(cancellationToken);
    }

    protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        this.PrepareExecution();
        return await inner.ExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);
    }

    void PrepareExecution()
    {
        // ODP.NET binds by position unless told otherwise — the core's SQL repeats placeholders
        // (e.g. @now twice in an insert), which only works with name-based binding.
        inner.BindByName = true;

        foreach (OracleParameter p in inner.Parameters)
        {
            if (p.ParameterName.StartsWith('@'))
                p.ParameterName = p.ParameterName[1..];

            // Past the VARCHAR2 bind limit the string must go over as a CLOB
            if (p.Value is string s && s.Length > 4000)
                p.OracleDbType = OracleDbType.Clob;
        }
    }

    internal static string Rewrite(string sql)
    {
        if (string.IsNullOrWhiteSpace(sql))
            return sql;

        var text = sql.Trim();
        var isPlSqlBlock = text.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase)
            || text.StartsWith("DECLARE", StringComparison.OrdinalIgnoreCase);

        if (!isPlSqlBlock)
        {
            while (text.EndsWith(';'))
                text = text[..^1].TrimEnd();

            // MSSQL idiom for "OFFSET/FETCH without an order" — Oracle neither supports
            // subqueries in ORDER BY nor requires an ORDER BY for OFFSET/FETCH.
            text = text.Replace(" ORDER BY (SELECT NULL)", "");

            if (text.StartsWith("SELECT CASE WHEN EXISTS", StringComparison.OrdinalIgnoreCase) &&
                text.EndsWith("END", StringComparison.OrdinalIgnoreCase))
                text += " FROM DUAL";
        }

        return RewritePlaceholders(text);
    }

    // Turns each @name placeholder into :name, leaving alone anything that only looks like one inside a string
    // literal ('a@acme.com', '$.x?(@.y == 1)'), an Oracle q-quoted literal (q'[...]', used by the PL/SQL DDL), a
    // quoted identifier or a comment.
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
                sb.Append(':');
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
        if (c is 'q' or 'Q' && next == '\'' && start + 2 < sql.Length && (start == 0 || !IsIdentifierPart(sql[start - 1])))
        {
            var closer = sql[start + 2] switch
            {
                '[' => ']',
                '{' => '}',
                '(' => ')',
                '<' => '>',
                var d => d
            };
            var close = sql.IndexOf(closer + "'", start + 3, StringComparison.Ordinal);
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
            inner.Dispose();
        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        await inner.DisposeAsync().ConfigureAwait(false);
        await base.DisposeAsync().ConfigureAwait(false);
    }
}
