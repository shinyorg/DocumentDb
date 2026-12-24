using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// A <c>Where</c> predicate with its values left open: the body references <see cref="Slots"/> where a one-off
/// predicate would hold captured values. A compiled filter (<see cref="CompiledFilter"/>) and the string grammar's
/// parse cache produce these, and apply them to a query with one value per slot.
/// </summary>
/// <remarks>
/// A relational query lowers the template to the <see cref="QueryNode"/> IR once per store and binds the values into
/// that IR on every execution (<see cref="TemplateBinder"/>), skipping recognition, path resolution and closure
/// extraction. Every other provider, and every relational path that wants the expression itself (projections,
/// grouping, change notifications), gets <see cref="Bind"/>: the same predicate with the values as constants.
/// </remarks>
sealed class FilterTemplate<T> where T : class
{
    readonly Dictionary<ParameterExpression, int> slotIndex;
    // Lowered IR per store. A compiled filter is typically a static field that outlives every store it runs against
    // (tenant stores come and go), so the cache must not pin them: it is keyed weakly on the store's serializer options
    // — the entry goes when the store does — and each options instance holds a bounded set of contexts, in case one
    // options instance is shared by many short-lived stores.
    const int ContextsPerOptions = 32;
    readonly ConditionalWeakTable<JsonSerializerOptions, ConcurrentDictionary<TemplateLoweringContext, PredicateNode?>> lowered = new();

    public FilterTemplate(ParameterExpression document, Expression body, IReadOnlyList<ParameterExpression> slots)
    {
        this.Document = document;
        this.Body = SpanContainsRewriter.Rewrite(body);
        this.Slots = slots;
        this.slotIndex = new Dictionary<ParameterExpression, int>(slots.Count);
        for (var i = 0; i < slots.Count; i++)
            this.slotIndex[slots[i]] = i;
    }

    public ParameterExpression Document { get; }
    public Expression Body { get; }
    public IReadOnlyList<ParameterExpression> Slots { get; }

    /// <summary>The predicate with <paramref name="values"/> in place of the slots — what a provider without a template path runs.</summary>
    public Expression<Func<T, bool>> Bind(IReadOnlyList<object?> values)
    {
        if (this.Slots.Count == 0)
            return Expression.Lambda<Func<T, bool>>(this.Body, this.Document);

        var body = new SlotSubstituter(this.slotIndex, values).Visit(this.Body);
        return Expression.Lambda<Func<T, bool>>(body, this.Document);
    }

    /// <summary>Applies the template to <paramref name="query"/> — natively where the query has a template path.</summary>
    public IDocumentQuery<T> ApplyTo(IDocumentQuery<T> query, object?[] values)
        => query is ITemplateFilterQuery<T> templated ? templated.Where(this, values) : query.Where(this.Bind(values));

    /// <summary>Number of lowered contexts held for <paramref name="options"/> — for tests.</summary>
    internal int LoweredContextCount(JsonSerializerOptions options)
        => this.lowered.TryGetValue(options, out var perOptions) ? perOptions.Count : 0;

    /// <summary>
    /// The template lowered for <paramref name="context"/>, or null when it cannot be lowered once for reuse — the
    /// caller then lowers <see cref="Bind"/>'s expression, which also surfaces any genuine translation error.
    /// </summary>
    public PredicateNode? Lowered(TemplateLoweringContext context)
    {
        var perOptions = this.lowered.GetValue(context.JsonOptions, static _ => new ConcurrentDictionary<TemplateLoweringContext, PredicateNode?>());
        if (perOptions.TryGetValue(context, out var node))
            return node;

        try
        {
            node = ExpressionLowerer.LowerTemplate(
                this.Body, this.slotIndex, context.JsonOptions, context.TypeInfo, context.Registry, context.Computed, context.SpatialPaths);
        }
        catch (Exception)
        {
            // Not reusable (an argument lowering needs the value of) or not translatable at all — either way the
            // bound expression decides, every time, exactly as a one-off predicate would.
            node = null;
        }
        if (perOptions.Count >= ContextsPerOptions)
            perOptions.Clear();
        perOptions.TryAdd(context, node);
        return node;
    }

    sealed class SlotSubstituter(Dictionary<ParameterExpression, int> slots, IReadOnlyList<object?> values) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node)
            => slots.TryGetValue(node, out var index) ? Expression.Constant(values[index], node.Type) : node;
    }
}

/// <summary>
/// Everything lowering a template depends on besides the template itself — all per-store references, compared by
/// identity, so one template caches one lowered IR per store (and per collection binding) it runs against, for as
/// long as that store's serializer options are alive.
/// </summary>
sealed record TemplateLoweringContext(
    JsonSerializerOptions JsonOptions,
    JsonTypeInfo? TypeInfo,
    FunctionTranslationRegistry? Registry,
    IReadOnlyDictionary<string, ComputedMapping>? Computed,
    IReadOnlySet<string>? SpatialPaths);

/// <summary>A query that can take a <see cref="FilterTemplate{T}"/> natively and reuse its lowered IR.</summary>
interface ITemplateFilterQuery<T> where T : class
{
    IDocumentQuery<T> Where(FilterTemplate<T> template, object?[] values);
}
