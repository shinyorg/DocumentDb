using System.Text;

namespace ShinyDocDbMyAdmin.Services;

/// <summary>
/// Decides whether a statement typed into the SQL console may run on a read-only connection.
/// </summary>
/// <remarks>
/// <para>
/// This is the first of two guards, and deliberately the paranoid one. The statement is tokenised -
/// string literals, quoted identifiers and comments are blanked first so their contents cannot hide or
/// fake a keyword - and then refused unless it starts with a read verb, is a single statement, and
/// contains <b>no</b> write keyword anywhere. Looking only at the first word is not enough:
/// <c>WITH x AS (SELECT 1) DELETE …</c>, <c>EXPLAIN ANALYZE DELETE …</c> (PostgreSQL executes it),
/// <c>WITH d AS (DELETE … RETURNING *) SELECT …</c>, <c>SELECT … INTO</c> and
/// <c>PRAGMA user_version = 1</c> all begin with a read verb.
/// </para>
/// <para>
/// It errs towards refusing: an unquoted column that happens to be called <c>update</c> or <c>set</c> is
/// refused too, and the fix is to quote it. The second guard is the execution itself, which runs a
/// read-only connection's statement in a transaction that is always rolled back (and, on SQLite, with
/// <c>query_only</c> on) - so a side effect this list misses still does not stick.
/// </para>
/// </remarks>
public static class SqlReadOnlyGuard
{
    static readonly HashSet<string> ReadVerbs = new(StringComparer.OrdinalIgnoreCase)
    {
        "select", "with", "show", "explain", "describe", "desc", "pragma", "values"
    };

    /// <summary>Keywords that write, change state or run arbitrary code - refused anywhere in the statement.</summary>
    static readonly HashSet<string> WriteKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        // DML
        "insert", "update", "delete", "merge", "upsert", "into", "set", "truncate", "returning",
        // DDL / DCL
        "drop", "alter", "create", "rename", "grant", "revoke", "comment",
        // engine maintenance and file access
        "attach", "detach", "vacuum", "reindex", "analyze", "analyse", "optimize", "repair", "cluster",
        "checkpoint", "refresh", "copy", "load", "import", "backup", "restore", "dbcc", "flush", "purge",
        "reset", "install", "uninstall", "outfile", "dumpfile",
        // procedural / session control
        "call", "exec", "execute", "do", "prepare", "deallocate", "handler", "lock", "unlock", "kill",
        "shutdown", "notify", "listen", "begin", "commit", "rollback", "savepoint", "release",
        "reconfigure", "openrowset", "opendatasource", "bulk",
        // functions with side effects reachable from a SELECT
        "load_extension", "nextval", "setval", "set_config", "lo_import", "lo_export", "lo_unlink",
        "pg_terminate_backend", "pg_cancel_backend", "pg_reload_conf", "pg_rotate_logfile",
        "pg_advisory_lock", "pg_advisory_xact_lock", "dblink_exec", "xp_cmdshell", "get_lock"
    };

    /// <summary>
    /// SQLite pragmas that only report when given no value. Anything else - and any pragma with <c>=</c> or
    /// an argument - is refused: <c>wal_checkpoint</c>, <c>optimize</c> and <c>incremental_vacuum</c> write
    /// without an <c>=</c>, and <c>PRAGMA user_version(5)</c> is the same assignment as
    /// <c>PRAGMA user_version = 5</c>.
    /// </summary>
    static readonly HashSet<string> ReadOnlyPragmas = new(StringComparer.OrdinalIgnoreCase)
    {
        "table_list", "integrity_check", "quick_check", "foreign_key_check", "database_list",
        "compile_options", "user_version", "schema_version", "application_id", "page_count", "page_size",
        "freelist_count", "journal_mode", "encoding", "collation_list", "function_list", "module_list",
        "pragma_list", "data_version", "query_only", "foreign_keys", "auto_vacuum"
    };

    /// <summary>
    /// Introspection pragmas whose one argument names a table or index rather than assigning a value, so
    /// <c>PRAGMA table_info(documents)</c> stays usable.
    /// </summary>
    static readonly HashSet<string> ReadOnlyPragmasWithArgument = new(StringComparer.OrdinalIgnoreCase)
    {
        "table_info", "table_xinfo", "table_list", "index_list", "index_info", "index_xinfo",
        "foreign_key_list", "foreign_key_check", "integrity_check", "quick_check"
    };

    /// <summary>True when <paramref name="sql"/> is a single statement that only reads.</summary>
    public static bool IsReadOnly(string? sql)
    {
        if (string.IsNullOrWhiteSpace(sql))
            return false;

        var code = Blank(sql);
        if (code is null)
            return false; // an unterminated literal or comment - refuse rather than guess where it ends

        // One statement only. A trailing semicolon is fine; anything after it is a second statement.
        var body = code.TrimEnd().TrimEnd(';');
        if (body.Contains(';'))
            return false;

        var words = Words(body);
        if (words.Count == 0 || !ReadVerbs.Contains(words[0]))
            return false;

        if (words.Any(WriteKeywords.Contains))
            return false;

        return !words[0].Equals("pragma", StringComparison.OrdinalIgnoreCase) || IsReadOnlyPragma(body, words);
    }

    static bool IsReadOnlyPragma(string body, IReadOnlyList<string> words)
    {
        if (body.Contains('='))
            return false;

        // PRAGMA name | PRAGMA schema.name | PRAGMA name(arg): the pragma's own name is the last word
        // before any argument list.
        var parts = body.Split('(', 2);
        var headWords = Words(parts[0]);
        if (headWords.Count is < 2 or > 3)
            return false;

        var name = headWords[^1];
        if (parts.Length == 1)
            return ReadOnlyPragmas.Contains(name);

        // One argument, nothing after the closing parenthesis.
        var argument = parts[1].TrimEnd();
        return ReadOnlyPragmasWithArgument.Contains(name)
               && argument.EndsWith(')')
               && !argument[..^1].Contains(')')
               && words.Count <= headWords.Count + 1;
    }

    static List<string> Words(string text)
    {
        var words = new List<string>();
        var current = new StringBuilder();

        foreach (var c in text)
        {
            if (char.IsLetterOrDigit(c) || c is '_' or '$')
            {
                current.Append(c);
            }
            else if (current.Length > 0)
            {
                words.Add(current.ToString());
                current.Clear();
            }
        }

        if (current.Length > 0)
            words.Add(current.ToString());

        return words;
    }

    /// <summary>
    /// Replaces the contents of string literals, quoted identifiers and comments with a space, so only code
    /// is left to inspect. Returns null - refuse - when a literal or comment never closes, or when the text
    /// uses a form the dialects disagree about, since a disagreement is exactly where a statement can look
    /// like a literal to this guard and like code to the server:
    /// <list type="bullet">
    /// <item>a backslash inside quotes (an escape in MySQL, a plain character in PostgreSQL and SQLite);</item>
    /// <item><c>#</c> (a MySQL comment, a PostgreSQL operator, a SQL Server temp table);</item>
    /// <item><c>--</c> not followed by whitespace (MySQL only treats <c>-- </c> as a comment);</item>
    /// <item><c>/*!</c> (MySQL runs it) and nested <c>/*</c> (PostgreSQL nests, MySQL does not);</item>
    /// <item>PostgreSQL dollar quotes and Oracle <c>q'…'</c> quotes.</item>
    /// </list>
    /// </summary>
    static string? Blank(string sql)
    {
        var output = new StringBuilder(sql.Length);
        var i = 0;

        while (i < sql.Length)
        {
            var c = sql[i];
            var next = i + 1 < sql.Length ? sql[i + 1] : '\0';
            var previous = i > 0 ? sql[i - 1] : ' ';
            int end;

            if (c == '#')
                return null;

            if (c == '-' && next == '-')
            {
                var after = i + 2 < sql.Length ? sql[i + 2] : '\n';
                if (!char.IsWhiteSpace(after))
                    return null;

                end = sql.IndexOf('\n', i);
                end = end < 0 ? sql.Length : end;
            }
            else if (c == '/' && next == '*')
            {
                var close = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                if (close < 0)
                    return null;

                var comment = sql[(i + 2)..close];
                if (comment.StartsWith('!') || comment.Contains("/*", StringComparison.Ordinal))
                    return null;

                end = close + 2;
            }
            else if (c is '\'' or '"' or '`')
            {
                // q'[…]' / nq'[…]': Oracle's alternative quoting, whose closing quote is not the next one.
                if (c == '\'' && IsOracleQuote(sql, i))
                    return null;

                end = QuotedEnd(sql, i, c);
                if (end < 0)
                    return null;
            }
            else if (c == '$' && !IsIdentifierChar(previous) && IsDollarTag(sql, i))
            {
                return null;
            }
            else
            {
                output.Append(c);
                i++;
                end = -1;
            }

            if (end >= 0)
            {
                // A literal is a value, not a separator: keep a placeholder so "a'x'b" stays three tokens.
                output.Append(' ');
                i = end;
            }
        }

        return output.ToString();
    }

    /// <summary>True when the quote at <paramref name="quote"/> is preceded by a lone <c>q</c> or <c>nq</c>.</summary>
    static bool IsOracleQuote(string sql, int quote)
    {
        if (quote == 0 || sql[quote - 1] is not ('q' or 'Q'))
            return false;

        var before = quote >= 2 ? sql[quote - 2] : ' ';
        if (before is 'n' or 'N')
            before = quote >= 3 ? sql[quote - 3] : ' ';

        return !IsIdentifierChar(before);
    }

    static bool IsIdentifierChar(char c) => char.IsLetterOrDigit(c) || c is '_' or '$';

    /// <summary>
    /// The index just past the closing quote, honouring doubled quotes; -1 when it never closes or holds a
    /// backslash.
    /// </summary>
    static int QuotedEnd(string sql, int start, char quote)
    {
        var i = start + 1;
        while (i < sql.Length)
        {
            if (sql[i] == '\\')
                return -1;

            if (sql[i] == quote)
            {
                if (i + 1 < sql.Length && sql[i + 1] == quote)
                    i += 2;
                else
                    return i + 1;
            }
            else
            {
                i++;
            }
        }

        return -1;
    }

    /// <summary>A PostgreSQL dollar-quote opener (<c>$$</c> or <c>$tag$</c>) at <paramref name="start"/>.</summary>
    static bool IsDollarTag(string sql, int start)
    {
        var i = start + 1;
        while (i < sql.Length && (char.IsLetterOrDigit(sql[i]) || sql[i] == '_'))
            i++;

        // $1 is a positional parameter, not a tag.
        return i < sql.Length && sql[i] == '$' && !(i > start + 1 && char.IsDigit(sql[start + 1]));
    }
}
