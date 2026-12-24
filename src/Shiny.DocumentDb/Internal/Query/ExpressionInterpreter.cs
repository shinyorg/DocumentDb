using System.Collections;
using System.Globalization;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;

namespace Shiny.DocumentDb.Internal.Query;

/// <summary>
/// Evaluates a LINQ expression tree against an input value by walking the tree with reflection — never
/// calling <see cref="Expression{TDelegate}.Compile()"/>. This keeps the in-memory providers (LiteDB,
/// IndexedDB) and client-side filter paths free of <c>RequiresDynamicCode</c> (IL3050): there is no
/// runtime IL generation, only reflection invocation of members already resolved in the expression tree.
/// </summary>
static class ExpressionInterpreter
{
    /// <summary>Builds a compile-free delegate equivalent to <paramref name="expr"/>.Compile().</summary>
    public static Func<T, TResult> Interpret<T, TResult>(Expression<Func<T, TResult>> expr)
    {
        expr = SpanContainsRewriter.Rewrite(expr);
        var param = expr.Parameters[0];
        var body = expr.Body;
        return arg =>
        {
            var result = Evaluate(body, param, arg);
            return result is null or NoMatch ? default! : (TResult)ChangeType(result, typeof(TResult));
        };
    }

    /// <summary>Evaluates a closed (parameter-free) expression — e.g. a captured value or computed
    /// constant — without compiling. Replaces <c>Expression.Lambda(expr).Compile().DynamicInvoke()</c>.</summary>
    public static object? EvaluateClosed(Expression expr) => Evaluate(expr, null, null);

    static object? Evaluate(Expression node, ParameterExpression? param, object? arg) => node switch
    {
        // A schema-free field: read the JSON path straight off the document rather than reflecting over a
        // CLR member that does not exist. Checked first — it is an Extension node, so nothing else matches it.
        DocumentFieldExpression f => DynamicFieldReader.Read(arg as System.Text.Json.Nodes.JsonNode, f.JsonPath, f.ClrType),
        ParameterExpression p when p == param => arg,
        ConstantExpression c => c.Value,
        MemberExpression m => EvaluateMember(m, param, arg),
        UnaryExpression u => EvaluateUnary(u, param, arg),
        BinaryExpression b => EvaluateBinary(b, param, arg),
        MethodCallExpression mc => EvaluateCall(mc, param, arg),
        TypeBinaryExpression { NodeType: ExpressionType.TypeIs } typeIs => Evaluate(typeIs.Expression, param, arg) is { } tested
            && tested is not NoMatch
            && typeIs.TypeOperand.IsInstanceOfType(tested),
        ConditionalExpression cond => (bool)Evaluate(cond.Test, param, arg)!
            ? Evaluate(cond.IfTrue, param, arg)
            : Evaluate(cond.IfFalse, param, arg),
        NewExpression n => EvaluateNew(n, param, arg),
        MemberInitExpression mi => EvaluateMemberInit(mi, param, arg),
        _ => throw new NotSupportedException($"Expression '{node.NodeType}' is not supported by the in-memory interpreter.")
    };

    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "Members come from expression trees over preserved model types.")]
    static object? EvaluateMemberInit(MemberInitExpression mi, ParameterExpression? param, object? arg)
    {
        var obj = EvaluateNew(mi.NewExpression, param, arg);
        foreach (var binding in mi.Bindings)
        {
            if (binding is not MemberAssignment ma)
                throw new NotSupportedException($"Member binding '{binding.BindingType}' is not supported by the in-memory interpreter.");

            var value = Evaluate(ma.Expression, param, arg);
            switch (ma.Member)
            {
                case PropertyInfo pi: pi.SetValue(obj, Coerce(value, pi.PropertyType)); break;
                case FieldInfo fi: fi.SetValue(obj, Coerce(value, fi.FieldType)); break;
                default: throw new NotSupportedException($"Member '{ma.Member.Name}' is not assignable.");
            }
        }
        return obj;
    }

    static object? EvaluateMember(MemberExpression m, ParameterExpression? param, object? arg)
    {
        var target = m.Expression == null ? null : Evaluate(m.Expression, param, arg);
        if (target is NoMatch)
            return NoMatch.Instance;
        return m.Member switch
        {
            PropertyInfo pi => pi.GetValue(target),
            FieldInfo fi => fi.GetValue(target),
            _ => throw new NotSupportedException($"Member '{m.Member.Name}' is not supported.")
        };
    }

    static object? EvaluateUnary(UnaryExpression u, ParameterExpression? param, object? arg)
    {
        if (u.NodeType == ExpressionType.Quote)
            return ((LambdaExpression)u.Operand);

        var operand = Evaluate(u.Operand, param, arg);
        if (operand is NoMatch || IsWrongUnionCase(u, operand))
            return NoMatch.Instance;
        return u.NodeType switch
        {
            ExpressionType.Convert or ExpressionType.ConvertChecked => operand is null ? null : ChangeType(operand, Nullable.GetUnderlyingType(u.Type) ?? u.Type),
            ExpressionType.Not => operand is bool b ? !b : ~Convert.ToInt64(operand),
            ExpressionType.Negate or ExpressionType.NegateChecked => -Convert.ToDouble(operand, CultureInfo.InvariantCulture),
            ExpressionType.TypeAs => u.Type.IsInstanceOfType(operand) ? operand : null,
            _ => throw new NotSupportedException($"Unary '{u.NodeType}' is not supported.")
        };
    }

    static object? EvaluateBinary(BinaryExpression b, ParameterExpression? param, object? arg)
    {
        // Short-circuit logical operators.
        if (b.NodeType == ExpressionType.AndAlso)
            return Evaluate(b.Left, param, arg) is true && Evaluate(b.Right, param, arg) is true;
        if (b.NodeType == ExpressionType.OrElse)
            return Evaluate(b.Left, param, arg) is true || Evaluate(b.Right, param, arg) is true;

        var left = Evaluate(b.Left, param, arg);
        var right = Evaluate(b.Right, param, arg);

        // A union value cast to a case it does not hold matches nothing — as a server-side query, which compares
        // against a JSON value of another kind, would — rather than failing the cast.
        if (left is NoMatch || right is NoMatch)
            return b.NodeType switch
            {
                ExpressionType.NotEqual => true,
                ExpressionType.Equal or ExpressionType.LessThan or ExpressionType.LessThanOrEqual
                    or ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual => false,
                _ => NoMatch.Instance
            };

        switch (b.NodeType)
        {
            case ExpressionType.Equal: return AreEqual(left, right);
            case ExpressionType.NotEqual: return !AreEqual(left, right);
            case ExpressionType.Coalesce: return left ?? right;
        }

        if (b.NodeType is ExpressionType.AndAlso or ExpressionType.OrElse)
            throw new NotSupportedException();

        // Arithmetic / bitwise / relational on numerics.
        if (b.NodeType is ExpressionType.And or ExpressionType.Or or ExpressionType.ExclusiveOr)
        {
            var l = Convert.ToInt64(left);
            var r = Convert.ToInt64(right);
            return b.NodeType switch
            {
                ExpressionType.And => l & r,
                ExpressionType.Or => l | r,
                _ => l ^ r
            };
        }

        if (left is string || right is string)
        {
            if (b.NodeType == ExpressionType.Add)
                return string.Concat(left, right);
        }

        // Relational comparison over values that are ordered but not numeric — dates, times, strings, Guids,
        // enums. Numerics keep going through double below, which is what makes mixed int/long/decimal
        // comparisons work. NULL on either side is never true, matching the SQL the relational providers emit
        // for the same predicate.
        if (b.NodeType is ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual or ExpressionType.LessThan or ExpressionType.LessThanOrEqual
            && (left is null || right is null || !IsNumeric(left) || !IsNumeric(right)))
        {
            if (left is null || right is null)
                return false;

            var order = CompareOrdered(left, right);
            return b.NodeType switch
            {
                ExpressionType.GreaterThan => order > 0,
                ExpressionType.GreaterThanOrEqual => order >= 0,
                ExpressionType.LessThan => order < 0,
                _ => order <= 0
            };
        }

        var dl = Convert.ToDouble(left, CultureInfo.InvariantCulture);
        var dr = Convert.ToDouble(right, CultureInfo.InvariantCulture);
        return b.NodeType switch
        {
            ExpressionType.GreaterThan => dl > dr,
            ExpressionType.GreaterThanOrEqual => dl >= dr,
            ExpressionType.LessThan => dl < dr,
            ExpressionType.LessThanOrEqual => dl <= dr,
            ExpressionType.Add => dl + dr,
            ExpressionType.Subtract => dl - dr,
            ExpressionType.Multiply => dl * dr,
            ExpressionType.Divide => dl / dr,
            ExpressionType.Modulo => dl % dr,
            _ => throw new NotSupportedException($"Binary '{b.NodeType}' is not supported.")
        };
    }

    static object? EvaluateCall(MethodCallExpression mc, ParameterExpression? param, object? arg)
    {
        // Grouped aggregate markers (g.Count()/g.Sum(x => x.Total)/…) — compute over the materialized
        // group's members instead of invoking the throwing marker method.
        if (mc.Method.DeclaringType == typeof(Sql) && Evaluate(mc.Arguments[0], param, arg) is IMaterializedGroup<object> group)
            return EvaluateGroupAggregate(mc, group.Members, param, arg);

        var target = mc.Object == null ? null : Evaluate(mc.Object, param, arg);
        if (target is NoMatch)
            return NoMatch.Instance;

        // Enumerable methods with a lambda (predicate/selector) — iterate and interpret the lambda per
        // element instead of building a delegate, which would need Expression.Compile() or MakeGenericMethod.
        if (mc.Method.DeclaringType == typeof(Enumerable) && mc.Arguments.Count == 2
            && Unquote(mc.Arguments[1]) is LambdaExpression lambda)
        {
            var source = (Evaluate(mc.Arguments[0], param, arg) as IEnumerable ?? Array.Empty<object?>()).Cast<object?>();
            var p = lambda.Parameters[0];
            bool Pred(object? e) => (bool)Evaluate(lambda.Body, p, e)!;
            return mc.Method.Name switch
            {
                "Any" => source.Any(Pred),
                "All" => source.All(Pred),
                "Count" => source.Count(Pred),
                "First" => source.First(Pred),
                "FirstOrDefault" => source.FirstOrDefault(Pred),
                "Single" => source.Single(Pred),
                "SingleOrDefault" => source.SingleOrDefault(Pred),
                "Where" => source.Where(Pred).ToList(),
                "Select" => source.Select(e => Evaluate(lambda.Body, p, e)).ToList(),
                _ => throw new NotSupportedException($"Enumerable.{mc.Method.Name} with a lambda is not supported by the in-memory interpreter.")
            };
        }

        var args = new object?[mc.Arguments.Count];
        for (var i = 0; i < mc.Arguments.Count; i++)
            args[i] = Evaluate(mc.Arguments[i], param, arg);

        return mc.Method.Invoke(target, args);
    }

    static object? EvaluateGroupAggregate(MethodCallExpression mc, IReadOnlyList<object> members, ParameterExpression? param, object? arg)
    {
        if (mc.Method.Name == "Count")
            return members.Count;

        var lambda = (LambdaExpression)Unquote(mc.Arguments[^1]);
        var lp = lambda.Parameters[0];
        var values = members.Select(m => Evaluate(lambda.Body, lp, m)).Where(v => v != null).ToList();

        switch (mc.Method.Name)
        {
            case "Avg":
                return values.Count == 0 ? 0d : values.Average(v => Convert.ToDouble(v, CultureInfo.InvariantCulture));
            case "Sum":
                if (values.Count == 0) return 0m;
                return values.Any(v => v is double or float)
                    ? values.Sum(v => Convert.ToDouble(v, CultureInfo.InvariantCulture))
                    : values.Aggregate(0m, (a, v) => a + Convert.ToDecimal(v, CultureInfo.InvariantCulture));
            case "Min":
                // Comparable-based (not numeric-coerced) so Min/Max work over dates and strings too, matching
                // the relational MIN/MAX over a typed column.
                return values.Count == 0 ? null : values.Min();
            case "Max":
                return values.Count == 0 ? null : values.Max();
            default:
                throw new NotSupportedException($"Sql.{mc.Method.Name} is not supported by the in-memory interpreter.");
        }
    }

    static Expression Unquote(Expression e) => e is UnaryExpression { NodeType: ExpressionType.Quote } u ? u.Operand : e;

    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "Constructor and member types come from expression trees over preserved model types.")]
    static object? EvaluateNew(NewExpression n, ParameterExpression? param, object? arg)
    {
        var args = new object?[n.Arguments.Count];
        for (var i = 0; i < n.Arguments.Count; i++)
            args[i] = Evaluate(n.Arguments[i], param, arg);
        return n.Constructor!.Invoke(args);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2067", Justification = "Target types come from expression trees over preserved model types.")]
    static object? Coerce(object? value, Type target)
    {
        if (value == null || target.IsInstanceOfType(value))
            return value;
        var underlying = Nullable.GetUnderlyingType(target) ?? target;
        if (underlying.IsEnum)
            return Enum.ToObject(underlying, value);
        return value is IConvertible ? Convert.ChangeType(value, underlying, CultureInfo.InvariantCulture) : value;
    }

    // (int)x.Ref.Value where the union holds a string: a cast of a C# union's value to a case it does not hold.
    static bool IsWrongUnionCase(UnaryExpression u, object? operand)
        => u.NodeType is ExpressionType.Convert or ExpressionType.ConvertChecked
           && operand != null
           && ClosureValueExtractor.StripConvert(u.Operand) is MemberExpression member
           && UnionSupport.IsUnionValue(member)
           && !(Nullable.GetUnderlyingType(u.Type) ?? u.Type).IsInstanceOfType(operand);

    /// <summary>The value of a union cast to a case it does not hold: propagates through member access and calls,
    /// compares as unequal to everything, and makes a predicate false.</summary>
    sealed class NoMatch
    {
        public static readonly NoMatch Instance = new();
    }

    static bool AreEqual(object? a, object? b)
    {
        if (a is null || b is null)
            return a is null && b is null;
        if (a.GetType() != b.GetType() && a is IConvertible && b is IConvertible)
            return Equals(Convert.ToDouble(a, CultureInfo.InvariantCulture), Convert.ToDouble(b, CultureInfo.InvariantCulture));
        return Equals(a, b);
    }

    static bool IsNumeric(object value) => Type.GetTypeCode(value.GetType()) is
        TypeCode.Byte or TypeCode.SByte or TypeCode.Int16 or TypeCode.UInt16 or TypeCode.Int32 or TypeCode.UInt32
        or TypeCode.Int64 or TypeCode.UInt64 or TypeCode.Single or TypeCode.Double or TypeCode.Decimal;

    /// <summary>
    /// Orders two non-numeric values. Same-type values compare through <see cref="IComparable"/>; a
    /// <see cref="DateTime"/> compared against a <see cref="DateTimeOffset"/> (which the query surface allows,
    /// since a stored date can be read back as either) is normalized to UTC first.
    /// </summary>
    static int CompareOrdered(object left, object right)
    {
        if (left.GetType() == right.GetType() && left is IComparable same)
            return same.CompareTo(right);

        if (left is DateTimeOffset or DateTime && right is DateTimeOffset or DateTime)
            return ToOffset(left).CompareTo(ToOffset(right));

        if (left is IComparable comparable)
            return comparable.CompareTo(ChangeType(right, left.GetType()));

        throw new NotSupportedException($"Values of type '{left.GetType().Name}' cannot be ordered in memory.");

        static DateTimeOffset ToOffset(object value)
            => value is DateTimeOffset offset ? offset : new DateTimeOffset(DateTime.SpecifyKind((DateTime)value, DateTimeKind.Utc));
    }

    [UnconditionalSuppressMessage("Trimming", "IL2067", Justification = "Target types come from expression trees over preserved model types.")]
    static object ChangeType(object value, Type target)
    {
        if (target == typeof(object) || target.IsInstanceOfType(value))
            return value;
        if (target.IsEnum)
            return Enum.ToObject(target, value);
        return value is IConvertible ? Convert.ChangeType(value, target, CultureInfo.InvariantCulture) : value;
    }
}
