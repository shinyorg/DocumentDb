using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization.Metadata;

namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// Parse cache for the typed string grammar (<c>Where("…")</c>, <c>Where($"…")</c> and string compiled filters). A
/// filter is parsed once per (text, document metadata, argument shape) into a <see cref="FilterTemplate{T}"/> whose
/// slots stand where the interpolated values were; later calls only coerce their values into those slots. The argument
/// shape — each value's runtime type, or null — is part of the key because the grammar branches on it (a null becomes
/// <c>IS NULL</c>, a type picks a union case and the coercion).
/// </summary>
static class FilterTemplateCache
{
    // A filter whose parse depends on an argument's value (a geometry, a Lucene query, a distance, an IN list item)
    // can't be reused; remembering that skips the attempt next time.
    static readonly object NotReusable = new();

    // Filter text is user input and may be assembled per call, so the cache is bounded: past the cap it starts over
    // rather than growing with every distinct string.
    const int Capacity = 1024;
    static readonly ConcurrentDictionary<Key, object> cache = new();

    /// <summary>Number of cached parses — for tests.</summary>
    internal static int Count => cache.Count;

    internal static void Clear() => cache.Clear();

    /// <summary>Whether a reusable template is cached for this filter and argument shape — for tests.</summary>
    internal static bool IsTemplated(string filter, IReadOnlyList<object?> args, object typeInfo, object? computed)
        => cache.TryGetValue(new Key(filter, typeInfo, computed, Shape(args)), out var cached) && cached != NotReusable;

    /// <summary>Applies the parsed <paramref name="filter"/> to <paramref name="query"/>, parsing only on a cache miss.</summary>
    public static IDocumentQuery<T> Where<T>(
        IDocumentQuery<T> query,
        string filter,
        IReadOnlyList<object?>? args,
        JsonTypeInfo<T> typeInfo,
        IReadOnlyDictionary<string, ComputedMapping>? computed) where T : class
    {
        args ??= [];
        var key = new Key(filter, typeInfo, computed, Shape(args));

        if (cache.TryGetValue(key, out var cached))
        {
            if (cached is Entry<T> entry)
                return entry.Template.ApplyTo(query, entry.Coerce(args));

            return query.Where(FilterExpressionParser.Parse(filter, args, typeInfo, computed));
        }

        var (template, values, parsed, cacheable) = Build(filter, args, typeInfo, computed);
        if (cacheable)
        {
            if (cache.Count >= Capacity)
                cache.Clear();
            cache.TryAdd(key, template ?? NotReusable);
        }

        return template != null ? template.Template.ApplyTo(query, values!) : query.Where(parsed!);
    }

    /// <returns>
    /// The template (null when the filter can't be reused) and its first values, or the parsed predicate when there is
    /// no template. <c>Cacheable</c> is false when the decline came from these particular argument values rather than
    /// the filter's shape, so a later call with other values still gets to build a template.
    /// </returns>
    static (Entry<T>? Template, object?[]? Values, Expression<Func<T, bool>>? Parsed, bool Cacheable) Build<T>(
        string filter,
        IReadOnlyList<object?> args,
        JsonTypeInfo<T> typeInfo,
        IReadOnlyDictionary<string, ComputedMapping>? computed) where T : class
    {
        // Placeholders are found again in the parsed tree by the identity of the value each one embedded, so every
        // argument has to be its own object: a repeated string or boxed value is copied, and anything that can't be
        // told apart from another value (a shared reference, the empty string, which literals also produce) is not
        // reused — for this call only, since it's these values that can't be told apart.
        var distinct = Distinct(args);
        if (distinct == null)
            return (null, null, FilterExpressionParser.Parse(filter, args, typeInfo, computed), false);

        var (lambda, uses, reusable) = FilterExpressionParser.ParseRecording(filter, distinct, typeInfo, computed);
        if (!reusable)
            return (null, null, lambda, true);

        // One slot per embedded value. The same placeholder used twice ("age >= {0} and age <= {0}") embeds the same
        // coerced object twice, and shares one slot; any other repeat can't be attributed to a single argument.
        var slotUses = new List<FilterExpressionParser.PlaceholderUse>(uses.Count);
        var bySlot = new Dictionary<object, int>(ReferenceEqualityComparer.Instance);
        foreach (var use in uses)
        {
            if (bySlot.TryGetValue(use.Value, out var existing))
            {
                if (slotUses[existing].ArgIndex != use.ArgIndex || slotUses[existing].Type != use.Type)
                    return (null, null, lambda, true);
            }
            else
            {
                bySlot.Add(use.Value, slotUses.Count);
                slotUses.Add(use);
            }
        }

        var slots = new ParameterExpression[slotUses.Count];
        var replacer = new PlaceholderReplacer(bySlot, slots);
        var body = replacer.Visit(lambda.Body);
        if (replacer.Found != slotUses.Count)
            return (null, null, lambda, true); // a placeholder went into a list or other compound value

        var entry = new Entry<T>(new FilterTemplate<T>(lambda.Parameters[0], body, slots), [.. slotUses]);
        var values = new object?[slotUses.Count];
        for (var i = 0; i < slotUses.Count; i++)
            values[i] = slotUses[i].Value;
        return (entry, values, null, true);
    }

    static IReadOnlyList<object?>? Distinct(IReadOnlyList<object?> args)
    {
        object?[]? copy = null;
        for (var i = 0; i < args.Count; i++)
        {
            var value = args[i];
            if (value is string { Length: 0 })
                return null;

            var shared = value != null && Enumerable.Range(0, i).Any(j => ReferenceEquals((copy ?? (IReadOnlyList<object?>)args)[j], value));
            if (shared)
            {
                copy ??= [.. args];
                if (value is string s)
                    copy[i] = new string(s.AsSpan());
                else if (value!.GetType().IsValueType)
                    copy[i] = CloneBox(value);
                else
                    return null;
            }
        }
        return copy ?? args;
    }

    // A fresh box of the same value. RuntimeHelpers.GetObjectValue hands a primitive (int, double, …) back as the same
    // box, which would leave two placeholders indistinguishable — "age >= {0} and age <= {0}" in a string compiled filter.
    static readonly Func<object, object> CloneBox = (Func<object, object>)Delegate.CreateDelegate(
        typeof(Func<object, object>),
        typeof(object).GetMethod("MemberwiseClone", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!);

    static Type?[] Shape(IReadOnlyList<object?> args)
    {
        if (args.Count == 0)
            return [];
        var shape = new Type?[args.Count];
        for (var i = 0; i < args.Count; i++)
            shape[i] = args[i]?.GetType();
        return shape;
    }

    sealed class Entry<T>(FilterTemplate<T> template, FilterExpressionParser.PlaceholderUse[] uses) where T : class
    {
        public FilterTemplate<T> Template => template;

        // Each slot's value, coerced exactly as the parser coerced the value it was built from.
        public object?[] Coerce(IReadOnlyList<object?> args)
        {
            var values = new object?[uses.Length];
            for (var i = 0; i < uses.Length; i++)
            {
                var use = uses[i];
                values[i] = FilterExpressionParser.CoercePlaceholder(args[use.ArgIndex]!, use.Type, use.Position);
            }
            return values;
        }
    }

    sealed class PlaceholderReplacer(Dictionary<object, int> bySlot, ParameterExpression[] slots) : ExpressionVisitor
    {
        public int Found { get; private set; }

        protected override Expression VisitConstant(ConstantExpression node)
        {
            if (node.Value is null || !bySlot.TryGetValue(node.Value, out var index))
                return node;

            if (slots[index] == null)
            {
                slots[index] = Expression.Parameter(node.Type, $"arg{index}");
                this.Found++;
            }
            else if (slots[index].Type != node.Type)
            {
                // One value embedded under two types — not a single slot. Leave it so the count check rejects it.
                this.Found = int.MinValue;
                return node;
            }
            return slots[index];
        }
    }

    sealed class Key(string filter, object typeInfo, object? computed, Type?[] shape) : IEquatable<Key>
    {
        readonly int hash = Hash(filter, typeInfo, computed, shape);

        public bool Equals(Key? other)
            => other != null
               && this.hash == other.hash
               && ReferenceEquals(typeInfo, other.TypeInfo)
               && ReferenceEquals(computed, other.Computed)
               && String.Equals(filter, other.Filter, StringComparison.Ordinal)
               && shape.AsSpan().SequenceEqual(other.Shape);

        public override bool Equals(object? obj) => this.Equals(obj as Key);
        public override int GetHashCode() => this.hash;

        string Filter => filter;
        object TypeInfo => typeInfo;
        object? Computed => computed;
        Type?[] Shape => shape;

        static int Hash(string filter, object typeInfo, object? computed, Type?[] shape)
        {
            var h = new HashCode();
            h.Add(filter, StringComparer.Ordinal);
            h.Add(RuntimeHelpers.GetHashCode(typeInfo));
            h.Add(computed is null ? 0 : RuntimeHelpers.GetHashCode(computed));
            foreach (var t in shape)
                h.Add(t);
            return h.ToHashCode();
        }
    }
}
