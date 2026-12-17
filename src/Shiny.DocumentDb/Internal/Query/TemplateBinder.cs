using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text.Json;

namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// Thrown while lowering a filter template when an argument sits where lowering needs its value rather than a
/// parameter (a geometry, a Lucene query, arithmetic it would fold). The template then binds by substitution instead.
/// </summary>
sealed class TemplateNotLowerableException(string reason) : Exception($"The filter template cannot be lowered once for reuse: {reason}.");

/// <summary>
/// Binds argument values into a lowered filter template (<see cref="ExpressionLowerer.LowerTemplate"/>), producing the
/// IR <see cref="ExpressionLowerer.Lower"/> would have produced for the same predicate with those values captured:
/// slots become <see cref="ConstantNode"/>s normalized the same way, a null argument collapses its comparison to the
/// null test, and an argument collection expands into an <see cref="InNode"/>. Subtrees without a slot are reused.
/// </summary>
static class TemplateBinder
{
    public static PredicateNode Bind(PredicateNode node, IReadOnlyList<object?> args, JsonSerializerOptions jsonOptions)
        => new Binder(args, jsonOptions).Predicate(node);

    sealed class Binder(IReadOnlyList<object?> args, JsonSerializerOptions jsonOptions)
    {
        public PredicateNode Predicate(PredicateNode node)
        {
            switch (node)
            {
                case SlotNullableCompareNode c:
                    return this.Read(c.Argument) is null ? this.Predicate(c.WhenNull) : this.Predicate(c.NonNull);

                case SlotInNode i:
                    return new InNode(this.Value(i.Item), this.Expand(i));

                case LogicalNode l:
                {
                    var left = this.Predicate(l.Left);
                    var right = this.Predicate(l.Right);
                    return ReferenceEquals(left, l.Left) && ReferenceEquals(right, l.Right) ? l : l with { Left = left, Right = right };
                }

                case NotNode n:
                {
                    var operand = this.Predicate(n.Operand);
                    return ReferenceEquals(operand, n.Operand) ? n : n with { Operand = operand };
                }

                case CompareNode c:
                {
                    var left = this.Value(c.Left);
                    var right = this.Value(c.Right);
                    return ReferenceEquals(left, c.Left) && ReferenceEquals(right, c.Right) ? c : c with { Left = left, Right = right };
                }

                case NullCheckExprNode n:
                {
                    var target = this.Value(n.Target);
                    return ReferenceEquals(target, n.Target) ? n : n with { Target = target };
                }

                case LikeNode like:
                {
                    var target = this.Value(like.Target);
                    // Lowering hands LIKE its raw argument (the emitter escapes it), not a normalized constant.
                    var argument = like.Argument is ParameterNode p ? this.Read(p) : like.Argument;
                    return ReferenceEquals(target, like.Target) && ReferenceEquals(argument, like.Argument)
                        ? like
                        : like with { Target = target, Argument = argument };
                }

                case InNode i:
                {
                    var item = this.Value(i.Item);
                    return ReferenceEquals(item, i.Item) ? i : i with { Item = item };
                }

                case AnyNode a when a.Predicate != null:
                {
                    var predicate = this.Predicate(a.Predicate);
                    return ReferenceEquals(predicate, a.Predicate) ? a : a with { Predicate = predicate };
                }

                case BoolValueNode b:
                {
                    var value = this.Value(b.Value);
                    return ReferenceEquals(value, b.Value) ? b : b with { Value = value };
                }

                case HasFlagNode h:
                {
                    var field = this.Value(h.Field);
                    var mask = this.Value(h.Mask);
                    return ReferenceEquals(field, h.Field) && ReferenceEquals(mask, h.Mask) ? h : h with { Field = field, Mask = mask };
                }

                default:
                    return node;
            }
        }

        ValueNode Value(ValueNode node)
        {
            switch (node)
            {
                case ParameterNode p:
                {
                    var value = this.Read(p);
                    if (p.EnumType != null && ExpressionLowerer.ToEnumJsonString(value, p.EnumType, jsonOptions) is { } name)
                        return new ConstantNode(name);
                    return new ConstantNode(ExpressionLowerer.NormalizeConstant(value, jsonOptions));
                }

                case CountSubqueryNode c:
                {
                    var predicate = this.Predicate(c.Predicate);
                    return ReferenceEquals(predicate, c.Predicate) ? c : c with { Predicate = predicate };
                }

                case ScalarFnNode s:
                {
                    var bound = this.Values(s.Args);
                    return bound == null ? s : s with { Args = bound };
                }

                case CustomFnNode f:
                {
                    var bound = this.Values(f.Args);
                    return bound == null ? f : f with { Args = bound };
                }

                case BitAndNode b:
                {
                    var left = this.Value(b.Left);
                    var right = this.Value(b.Right);
                    return ReferenceEquals(left, b.Left) && ReferenceEquals(right, b.Right) ? b : b with { Left = left, Right = right };
                }

                case ArithmeticNode a:
                {
                    var left = this.Value(a.Left);
                    var right = this.Value(a.Right);
                    return ReferenceEquals(left, a.Left) && ReferenceEquals(right, a.Right) ? a : a with { Left = left, Right = right };
                }

                default:
                    return node;
            }
        }

        // The argument list with every slot bound, or null when none of them held one (the caller keeps its node).
        ValueNode[]? Values(IReadOnlyList<ValueNode> nodes)
        {
            ValueNode[]? bound = null;
            for (var i = 0; i < nodes.Count; i++)
            {
                var value = this.Value(nodes[i]);
                if (bound == null && !ReferenceEquals(value, nodes[i]))
                {
                    bound = new ValueNode[nodes.Count];
                    for (var j = 0; j < i; j++)
                        bound[j] = nodes[j];
                }
                if (bound != null)
                    bound[i] = value;
            }
            return bound;
        }

        List<object?> Expand(SlotInNode node)
        {
            if (this.Read(node.Values) is not System.Collections.IEnumerable enumerable || enumerable is string)
                throw new NotSupportedException($"'Contains' requires a constant collection of values, found '{node.CollectionText}'.");

            var items = new List<object?>();
            foreach (var item in enumerable)
                items.Add(ExpressionLowerer.NormalizeConstant(item, jsonOptions));
            return items;
        }

        [UnconditionalSuppressMessage("Trimming", "IL2075",
            Justification = "The members come from the compiled filter's own expression tree, which roots them.")]
        object? Read(ParameterNode node)
        {
            var value = args[node.Slot];
            foreach (var member in node.Path)
            {
                value = member switch
                {
                    FieldInfo field => field.GetValue(value),
                    PropertyInfo property => property.GetValue(value),
                    _ => throw new NotSupportedException($"Member '{member.Name}' of a compiled filter argument cannot be read.")
                };
            }
            return value;
        }
    }
}
