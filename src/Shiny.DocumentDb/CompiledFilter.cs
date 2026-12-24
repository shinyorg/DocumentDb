using System.Linq.Expressions;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.Query;

namespace Shiny.DocumentDb;

/// <summary>
/// Creates compiled filters: <c>Where</c> predicates translated once and reused with new argument values, the
/// document-store counterpart of EF Core's compiled queries. Declare one as a <c>static readonly</c> field and apply it
/// with <c>query.Where(filter, args…)</c>; it composes with every other builder call (<c>OrderBy</c>, <c>Paginate</c>,
/// more <c>Where</c>s) and every terminal (<c>ToList</c>, <c>Count</c>, <c>ExecuteUpdate</c>, …).
/// </summary>
/// <remarks>
/// <para>
/// On the relational providers (SQLite, SQL Server, PostgreSQL, MySQL, MariaDB, Oracle, DuckDB, CockroachDB) the
/// predicate is lowered to the query IR once per store and each execution only binds its values — skipping expression
/// recognition, JSON path resolution and closure extraction (and, for the string form, parsing). The SQL produced is
/// identical to the one-off predicate's. Every other provider runs the same predicate with the values substituted as
/// constants, so a compiled filter is portable across all providers.
/// </para>
/// <para>
/// An argument used where translation needs its value up front — a geometry, a Lucene query, arithmetic between
/// arguments — still works, but binds by substitution on every call instead of reusing the lowered IR. A store with a
/// predicate rewriter registered for the type (field encryption) does the same, so the rewriter sees the values.
/// </para>
/// <para>
/// The string form uses the <c>Where("…")</c> grammar with positional placeholders — <c>"age &gt;= {0} and status == {1}"</c>
/// — standing where a literal value would. A placeholder inside a quoted string literal is plain text. Strings are parsed
/// on first use per argument shape (each argument's runtime type, or null) and cached from then on.
/// </para>
/// </remarks>
public static class CompiledFilter
{
    /// <summary>Compiles a LINQ predicate — the lambda's first parameter is the document.</summary>
    public static CompiledFilter<T> Create<T>(Expression<Func<T, bool>> predicate) where T : class
    {
        ArgumentNullException.ThrowIfNull(predicate);
        return new(new LinqCompiledFilter<T>(predicate));
    }

    /// <summary>Compiles a string-grammar filter.</summary>
    public static CompiledFilter<T> Create<T>(string filter) where T : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        return new(new StringCompiledFilter<T>(filter, 0));
    }

    /// <summary>Compiles a LINQ predicate over 1 argument — the lambda's first parameter is the document, the rest are the arguments.</summary>
    public static CompiledFilter<T, T1> Create<T, T1>(Expression<Func<T, T1, bool>> predicate) where T : class
    {
        ArgumentNullException.ThrowIfNull(predicate);
        return new(new LinqCompiledFilter<T>(predicate));
    }

    /// <summary>Compiles a string-grammar filter with placeholders <c>{0}</c>…<c>{0}</c>.</summary>
    public static CompiledFilter<T, T1> Create<T, T1>(string filter) where T : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        return new(new StringCompiledFilter<T>(filter, 1));
    }

    /// <summary>Compiles a LINQ predicate over 2 arguments — the lambda's first parameter is the document, the rest are the arguments.</summary>
    public static CompiledFilter<T, T1, T2> Create<T, T1, T2>(Expression<Func<T, T1, T2, bool>> predicate) where T : class
    {
        ArgumentNullException.ThrowIfNull(predicate);
        return new(new LinqCompiledFilter<T>(predicate));
    }

    /// <summary>Compiles a string-grammar filter with placeholders <c>{0}</c>…<c>{1}</c>.</summary>
    public static CompiledFilter<T, T1, T2> Create<T, T1, T2>(string filter) where T : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        return new(new StringCompiledFilter<T>(filter, 2));
    }

    /// <summary>Compiles a LINQ predicate over 3 arguments — the lambda's first parameter is the document, the rest are the arguments.</summary>
    public static CompiledFilter<T, T1, T2, T3> Create<T, T1, T2, T3>(Expression<Func<T, T1, T2, T3, bool>> predicate) where T : class
    {
        ArgumentNullException.ThrowIfNull(predicate);
        return new(new LinqCompiledFilter<T>(predicate));
    }

    /// <summary>Compiles a string-grammar filter with placeholders <c>{0}</c>…<c>{2}</c>.</summary>
    public static CompiledFilter<T, T1, T2, T3> Create<T, T1, T2, T3>(string filter) where T : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        return new(new StringCompiledFilter<T>(filter, 3));
    }

    /// <summary>Compiles a LINQ predicate over 4 arguments — the lambda's first parameter is the document, the rest are the arguments.</summary>
    public static CompiledFilter<T, T1, T2, T3, T4> Create<T, T1, T2, T3, T4>(Expression<Func<T, T1, T2, T3, T4, bool>> predicate) where T : class
    {
        ArgumentNullException.ThrowIfNull(predicate);
        return new(new LinqCompiledFilter<T>(predicate));
    }

    /// <summary>Compiles a string-grammar filter with placeholders <c>{0}</c>…<c>{3}</c>.</summary>
    public static CompiledFilter<T, T1, T2, T3, T4> Create<T, T1, T2, T3, T4>(string filter) where T : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filter);
        return new(new StringCompiledFilter<T>(filter, 4));
    }

}

/// <summary>A compiled <c>Where</c> predicate over <typeparamref name="T"/> — see <see cref="CompiledFilter"/>.</summary>
public sealed class CompiledFilter<T> where T : class
{
    internal CompiledFilter(CompiledFilterCore<T> core) => this.Core = core;

    internal CompiledFilterCore<T> Core { get; }
}

/// <summary>A compiled <c>Where</c> predicate over <typeparamref name="T"/> taking 1 argument — see <see cref="CompiledFilter"/>.</summary>
public sealed class CompiledFilter<T, T1> where T : class
{
    internal CompiledFilter(CompiledFilterCore<T> core) => this.Core = core;

    internal CompiledFilterCore<T> Core { get; }
}

/// <summary>A compiled <c>Where</c> predicate over <typeparamref name="T"/> taking 2 arguments — see <see cref="CompiledFilter"/>.</summary>
public sealed class CompiledFilter<T, T1, T2> where T : class
{
    internal CompiledFilter(CompiledFilterCore<T> core) => this.Core = core;

    internal CompiledFilterCore<T> Core { get; }
}

/// <summary>A compiled <c>Where</c> predicate over <typeparamref name="T"/> taking 3 arguments — see <see cref="CompiledFilter"/>.</summary>
public sealed class CompiledFilter<T, T1, T2, T3> where T : class
{
    internal CompiledFilter(CompiledFilterCore<T> core) => this.Core = core;

    internal CompiledFilterCore<T> Core { get; }
}

/// <summary>A compiled <c>Where</c> predicate over <typeparamref name="T"/> taking 4 arguments — see <see cref="CompiledFilter"/>.</summary>
public sealed class CompiledFilter<T, T1, T2, T3, T4> where T : class
{
    internal CompiledFilter(CompiledFilterCore<T> core) => this.Core = core;

    internal CompiledFilterCore<T> Core { get; }
}

/// <summary>Applies <see cref="CompiledFilter"/>s to a query.</summary>
public static class CompiledFilterExtensions
{
    /// <summary>Filters the query with a compiled filter. Combines with other <c>Where</c> clauses using AND.</summary>
    public static IDocumentQuery<T> Where<T>(this IDocumentQuery<T> query, CompiledFilter<T> filter) where T : class
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(filter);
        return filter.Core.ApplyTo(query, []);
    }

    /// <summary>Filters the query with a compiled filter, binding its arguments. Combines with other <c>Where</c> clauses using AND.</summary>
    public static IDocumentQuery<T> Where<T, T1>(this IDocumentQuery<T> query, CompiledFilter<T, T1> filter, T1 arg1) where T : class
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(filter);
        return filter.Core.ApplyTo(query, [arg1]);
    }

    /// <summary>Filters the query with a compiled filter, binding its arguments. Combines with other <c>Where</c> clauses using AND.</summary>
    public static IDocumentQuery<T> Where<T, T1, T2>(this IDocumentQuery<T> query, CompiledFilter<T, T1, T2> filter, T1 arg1, T2 arg2) where T : class
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(filter);
        return filter.Core.ApplyTo(query, [arg1, arg2]);
    }

    /// <summary>Filters the query with a compiled filter, binding its arguments. Combines with other <c>Where</c> clauses using AND.</summary>
    public static IDocumentQuery<T> Where<T, T1, T2, T3>(this IDocumentQuery<T> query, CompiledFilter<T, T1, T2, T3> filter, T1 arg1, T2 arg2, T3 arg3) where T : class
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(filter);
        return filter.Core.ApplyTo(query, [arg1, arg2, arg3]);
    }

    /// <summary>Filters the query with a compiled filter, binding its arguments. Combines with other <c>Where</c> clauses using AND.</summary>
    public static IDocumentQuery<T> Where<T, T1, T2, T3, T4>(this IDocumentQuery<T> query, CompiledFilter<T, T1, T2, T3, T4> filter, T1 arg1, T2 arg2, T3 arg3, T4 arg4) where T : class
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(filter);
        return filter.Core.ApplyTo(query, [arg1, arg2, arg3, arg4]);
    }

}


/// <summary>The shared implementation behind every <c>CompiledFilter</c> arity.</summary>
abstract class CompiledFilterCore<T> where T : class
{
    public abstract IDocumentQuery<T> ApplyTo(IDocumentQuery<T> query, object?[] args);
}

/// <summary>A LINQ compiled filter: its lambda's argument parameters are the template's slots.</summary>
sealed class LinqCompiledFilter<T>(LambdaExpression predicate) : CompiledFilterCore<T> where T : class
{
    readonly FilterTemplate<T> template = new(predicate.Parameters[0], predicate.Body, [.. predicate.Parameters.Skip(1)]);

    internal FilterTemplate<T> Template => this.template;

    public override IDocumentQuery<T> ApplyTo(IDocumentQuery<T> query, object?[] args) => this.template.ApplyTo(query, args);
}

/// <summary>
/// A string compiled filter: <c>{n}</c> placeholders are rewritten once into the interpolation placeholders the grammar
/// already understands, one per occurrence, and each application goes through the string parse cache.
/// </summary>
sealed class StringCompiledFilter<T> : CompiledFilterCore<T> where T : class
{
    readonly string format;
    readonly int[] occurrences;

    public StringCompiledFilter(string filter, int arity)
        => (this.format, this.occurrences) = ToPlaceholderFormat(filter, arity);

    /// <summary>The filter rewritten into interpolation placeholders — the parse cache's key text (for tests).</summary>
    internal string Format => this.format;

    public override IDocumentQuery<T> ApplyTo(IDocumentQuery<T> query, object?[] args)
    {
        var values = new object?[this.occurrences.Length];
        for (var i = 0; i < values.Length; i++)
            values[i] = args[this.occurrences[i]];

        return FilterTemplateCache.Where(
            query,
            this.format,
            values,
            DocumentQueryExtensions.ResolveTypeInfo(query, null),
            DocumentQueryExtensions.ResolveComputed(query));
    }

    // "{n}" outside a quoted literal becomes the sentinel-delimited placeholder FilterInterpolatedStringHandler writes,
    // numbered by occurrence; occurrences[k] is the argument occurrence k reads.
    static (string Format, int[] Occurrences) ToPlaceholderFormat(string filter, int arity)
    {
        var sb = new System.Text.StringBuilder(filter.Length);
        var occurrences = new List<int>();
        char? quote = null;
        var i = 0;
        while (i < filter.Length)
        {
            var c = filter[i];
            if (quote != null)
            {
                sb.Append(c);
                if (c == quote)
                {
                    var doubled = i + 1 < filter.Length && filter[i + 1] == quote;
                    if (doubled)
                    {
                        sb.Append(c);
                        i++;
                    }
                    else
                    {
                        quote = null;
                    }
                }
                i++;
            }
            else if (c is '\'' or '"')
            {
                quote = c;
                sb.Append(c);
                i++;
            }
            else if (c == '{' && TryReadIndex(filter, i, out var index, out var length))
            {
                if (index >= arity)
                    throw new ArgumentException(
                        $"Placeholder {{{index}}} is out of range — this compiled filter takes {arity} argument{(arity == 1 ? "" : "s")}.", nameof(filter));

                sb.Append(FilterInterpolatedStringHandler.PlaceholderSentinel)
                    .Append(occurrences.Count)
                    .Append(FilterInterpolatedStringHandler.PlaceholderSentinel);
                occurrences.Add(index);
                i += length;
            }
            else
            {
                sb.Append(c);
                i++;
            }
        }
        return (sb.ToString(), [.. occurrences]);
    }

    static bool TryReadIndex(string s, int start, out int index, out int length)
    {
        index = 0;
        length = 0;
        var end = start + 1;
        while (end < s.Length && char.IsAsciiDigit(s[end]))
            end++;
        if (end == start + 1 || end >= s.Length || s[end] != '}')
            return false;

        index = int.Parse(s.AsSpan(start + 1, end - start - 1), System.Globalization.CultureInfo.InvariantCulture);
        length = end - start + 1;
        return true;
    }
}
