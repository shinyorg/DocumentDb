using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;
using Microsoft.CodeAnalysis.Text;

namespace Shiny.DocumentDb.Generators;

/// <summary>
/// Checks string-grammar filters at build time: a constant <c>Where("…")</c> (and the <c>First</c>/<c>FirstOrDefault</c>/
/// <c>Single</c>/<c>SingleOrDefault</c> string shorthands), an interpolated <c>Where($"…")</c> and a
/// string <c>CompiledFilter.Create&lt;T, …&gt;("…")</c>. It tokenizes the filter the way the runtime lexer does and
/// reports unresolvable field paths (DDB010), syntax the lexer rejects (DDB011), unknown functions (DDB012) and
/// compiled-filter placeholders past the filter's arity (DDB013). Fields resolve against the document type's public
/// properties by C# name or <c>[JsonPropertyName]</c>, case-insensitively — the same rule the runtime binder uses.
/// </summary>
/// <remarks>
/// Only what can be decided without the runtime is checked: a path through a type the analyzer can't see into (a C#
/// union, <c>object</c>, an interface, a collection) stops being validated there, and filters built at run time are
/// not looked at. Everything reported here would throw on first use.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class FilterStringAnalyzer : DiagnosticAnalyzer
{
    const string QueryExtensions = "Shiny.DocumentDb.DocumentQueryExtensions";
    const string CompiledFilterType = "Shiny.DocumentDb.CompiledFilter";
    const string InterpolatedHandler = "Shiny.DocumentDb.FilterInterpolatedStringHandler";
    const string UnionInterface = "System.Runtime.CompilerServices.IUnion";
    const char Placeholder = '\0';

    // The DocumentQueryExtensions methods whose second parameter is a string-grammar filter (Where, plus the
    // First/Single shorthands that forward to it).
    static readonly HashSet<string> FilterMethods = new(System.StringComparer.Ordinal)
    {
        "Where", "First", "FirstOrDefault", "Single", "SingleOrDefault"
    };

    static readonly HashSet<string> Keywords = new(System.StringComparer.OrdinalIgnoreCase)
    {
        "and", "or", "not", "is", "null", "true", "false", "in", "as"
    };

    // Mirrors FilterExpressionParser.IsPredicateFunction / IsValueFunction.
    static readonly HashSet<string> Functions = new(System.StringComparer.OrdinalIgnoreCase)
    {
        "contains", "startswith", "endswith", "isnullorempty", "hasflag",
        "intersects", "disjoint", "within", "covers", "coveredby", "touches", "crosses", "overlaps", "geoequals", "withindistance",
        "lucenematch",
        "lower", "upper", "length", "trim", "ltrim", "rtrim", "substring", "replace", "indexof",
        "abs", "ceiling", "ceil", "floor", "round", "sqrt", "sign", "pow", "concat",
        "year", "month", "day", "hour", "minute", "second", "soundex", "distance", "lucenescore"
    };

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } = ImmutableArray.Create(
        Diagnostics.UnknownFilterField,
        Diagnostics.FilterSyntax,
        Diagnostics.UnknownFilterFunction,
        Diagnostics.PlaceholderOutOfRange);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterOperationAction(Analyze, OperationKind.Invocation);
    }

    static void Analyze(OperationAnalysisContext context)
    {
        var invocation = (IInvocationOperation)context.Operation;
        var method = invocation.TargetMethod;
        var container = method.ContainingType?.ToDisplayString();

        if (container == QueryExtensions && FilterMethods.Contains(method.Name) && method.TypeArguments.Length == 1)
        {
            var filterArg = invocation.Arguments.FirstOrDefault(a => a.Parameter?.Ordinal == 1 && IsFilterParameter(a.Parameter));
            if (filterArg != null)
                Check(context, filterArg, method.TypeArguments[0], arity: null);
        }
        else if (container == CompiledFilterType && method.Name == "Create" && method.TypeArguments.Length >= 1
                 && method.Parameters.Length == 1 && method.Parameters[0].Type.SpecialType == SpecialType.System_String)
        {
            Check(context, invocation.Arguments[0], method.TypeArguments[0], arity: method.TypeArguments.Length - 1);
        }
    }

    static bool IsFilterParameter(IParameterSymbol parameter)
        => parameter.Type.SpecialType == SpecialType.System_String
           || parameter.Type.ToDisplayString() == InterpolatedHandler;

    static void Check(OperationAnalysisContext context, IArgumentOperation argument, ITypeSymbol documentType, int? arity)
    {
        if (documentType is not INamedTypeSymbol named || named.TypeKind is not (TypeKind.Class or TypeKind.Struct))
            return;

        var (text, literal) = FilterText(argument);
        if (text == null)
            return;

        if (arity != null)
        {
            text = RewriteCompiledPlaceholders(text, arity.Value, out var outOfRange);
            if (outOfRange != null)
            {
                context.ReportDiagnostic(Diagnostic.Create(Diagnostics.PlaceholderOutOfRange, argument.Syntax.GetLocation(), outOfRange, arity.Value));
                return;
            }
        }

        List<Token> tokens;
        try
        {
            tokens = Tokenize(text);
        }
        catch (FilterSyntaxException ex)
        {
            context.ReportDiagnostic(Diagnostic.Create(Diagnostics.FilterSyntax, Locate(argument, literal, ex.Position, 1), ex.Message));
            return;
        }

        var identifiers = Enumerable.Range(0, tokens.Count)
            .Where(i => tokens[i].Kind == TokenKind.Identifier && !Keywords.Contains(tokens[i].Text));
        foreach (var i in identifiers)
        {
            var token = tokens[i];
            var isCall = i + 1 < tokens.Count && tokens[i + 1].Kind == TokenKind.LParen;
            if (isCall)
            {
                if (!Functions.Contains(token.Text))
                    context.ReportDiagnostic(Diagnostic.Create(Diagnostics.UnknownFilterFunction, Locate(argument, literal, token.Position, token.Text.Length), token.Text));
            }
            // The identifier after `is` / `is not` names a union case, not a field.
            else if (!IsAfterIs(tokens, i) && Resolve(named, token.Text) is { } missing)
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    Diagnostics.UnknownFilterField,
                    Locate(argument, literal, token.Position, token.Text.Length),
                    missing.Segment, missing.Type.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat)));
            }
        }
    }

    static bool IsAfterIs(List<Token> tokens, int i)
    {
        if (i >= 1 && IsKeyword(tokens[i - 1], "is"))
            return true;
        return i >= 2 && IsKeyword(tokens[i - 1], "not") && IsKeyword(tokens[i - 2], "is");
    }

    static bool IsKeyword(Token token, string keyword)
        => token.Kind == TokenKind.Identifier && string.Equals(token.Text, keyword, System.StringComparison.OrdinalIgnoreCase);

    // ── filter text ─────────────────────────────────────────────────────

    // The filter as the runtime sees it (interpolation holes become placeholders), and the literal token it came from
    // when positions inside it map one-to-one onto source — null when they don't (escapes, interpolation).
    static (string? Text, SyntaxToken? Literal) FilterText(IArgumentOperation argument)
    {
        var value = argument.Value;
        while (value is IConversionOperation conversion)
            value = conversion.Operand;

        if (value is IInterpolatedStringHandlerCreationOperation creation
            && creation.HandlerCreation.Type?.ToDisplayString() == InterpolatedHandler
            && creation.Content is IInterpolatedStringOperation interpolated)
        {
            var sb = new StringBuilder();
            foreach (var part in interpolated.Parts)
            {
                switch (part)
                {
                    case IInterpolatedStringTextOperation { Text.ConstantValue: { HasValue: true, Value: string s } }:
                        sb.Append(s);
                        break;
                    case IInterpolationOperation:
                    case IInterpolatedStringAppendOperation { AppendCall: IInvocationOperation { TargetMethod.Name: "AppendFormatted" } }:
                        sb.Append(Placeholder).Append('0').Append(Placeholder);
                        break;
                    case IInterpolatedStringAppendOperation { AppendCall: IInvocationOperation { TargetMethod.Name: "AppendLiteral" } append }
                        when append.Arguments.Length == 1 && append.Arguments[0].Value.ConstantValue is { HasValue: true, Value: string literalPart }:
                        sb.Append(literalPart);
                        break;
                    default:
                        return (null, null);
                }
            }
            return (sb.ToString(), null);
        }

        if (value.ConstantValue is not { HasValue: true, Value: string text })
            return (null, null);

        if (value.Syntax is LiteralExpressionSyntax literal
            && literal.Token.IsKind(SyntaxKind.StringLiteralToken)
            && literal.Token.Text.Length == text.Length + 2
            && literal.Token.Text[0] == '"')
        {
            return (text, literal.Token);
        }
        return (text, null);
    }

    // CompiledFilter.Create's "{n}" placeholders, outside quoted literals, become runtime placeholders.
    static string RewriteCompiledPlaceholders(string filter, int arity, out string? outOfRange)
    {
        outOfRange = null;
        var sb = new StringBuilder(filter.Length);
        char? quote = null;
        for (var i = 0; i < filter.Length; i++)
        {
            var c = filter[i];
            if (quote != null)
            {
                sb.Append(c);
                if (c == quote)
                {
                    var doubled = i + 1 < filter.Length && filter[i + 1] == quote;
                    if (doubled)
                        sb.Append(filter[++i]);
                    else
                        quote = null;
                }
            }
            else if (c is '\'' or '"')
            {
                quote = c;
                sb.Append(c);
            }
            else if (c == '{' && ReadIndex(filter, i, out var index, out var length))
            {
                // index is null when the digits overflow an int — out of range for any arity.
                if ((index == null || index >= arity) && outOfRange == null)
                    outOfRange = filter.Substring(i, length);
                sb.Append(Placeholder).Append('0').Append(Placeholder);
                i += length - 1;
            }
            else
            {
                sb.Append(c);
            }
        }
        return sb.ToString();
    }

    static bool ReadIndex(string s, int start, out int? index, out int length)
    {
        index = null;
        length = 0;
        var end = start + 1;
        while (end < s.Length && s[end] >= '0' && s[end] <= '9')
            end++;
        if (end == start + 1 || end >= s.Length || s[end] != '}')
            return false;

        // TryParse: "{99999999999}" must surface as DDB013, not an OverflowException that kills the analyzer (AD0001).
        if (int.TryParse(s.Substring(start + 1, end - start - 1), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var parsed))
            index = parsed;
        length = end - start + 1;
        return true;
    }

    static Location Locate(IArgumentOperation argument, SyntaxToken? literal, int position, int length)
    {
        if (literal is { } token)
        {
            var start = token.SpanStart + 1 + position;
            var end = System.Math.Min(start + System.Math.Max(length, 1), token.Span.End - 1);
            if (end > start)
                return Location.Create(token.SyntaxTree!, TextSpan.FromBounds(start, end));
        }
        return argument.Syntax.GetLocation();
    }

    // ── field resolution ────────────────────────────────────────────────

    // The first segment of the dotted path that doesn't resolve, and the type it was looked up on; null when the path
    // resolves, or leaves the part of the model the analyzer can see.
    static (string Segment, ITypeSymbol Type)? Resolve(INamedTypeSymbol root, string path)
    {
        ITypeSymbol current = root;
        foreach (var raw in path.Split('.'))
        {
            var segment = raw.Trim();
            if (segment.Length == 0)
                return (raw, current);

            if (!IsInspectable(current))
                return null;

            var property = FindProperty((INamedTypeSymbol)current, segment);
            if (property == null)
                return (segment, current);

            current = Unwrap(property.Type);
        }
        return null;
    }

    static bool IsInspectable(ITypeSymbol type)
    {
        if (type is not INamedTypeSymbol named || named.TypeKind is not (TypeKind.Class or TypeKind.Struct))
            return false;
        if (named.SpecialType != SpecialType.None || named.ContainingNamespace?.ToDisplayString().StartsWith("System") == true)
            return false;
        return !named.AllInterfaces.Any(i => i.ToDisplayString() == UnionInterface);
    }

    static ITypeSymbol Unwrap(ITypeSymbol type)
        => type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable
            ? nullable.TypeArguments[0]
            : type;

    static IPropertySymbol? FindProperty(INamedTypeSymbol type, string name)
    {
        for (var t = type; t != null; t = t.BaseType)
        {
            var match = t.GetMembers()
                .OfType<IPropertySymbol>()
                .Where(p => !p.IsStatic && !p.IsIndexer && p.DeclaredAccessibility == Accessibility.Public)
                .FirstOrDefault(p => string.Equals(p.Name, name, System.StringComparison.OrdinalIgnoreCase)
                                     || JsonName(p, name)
                                     || PolicyName(p.Name, name));
            if (match != null)
                return match;
        }
        return null;
    }

    // The runtime binder also matches the stored JSON name, which the store's JsonNamingPolicy may have rewritten
    // (first_name, FIRST_NAME for FirstName). The policy is configured at run time and invisible here, so accept any
    // name that only differs from the CLR name by case and word separators — no built-in policy produces anything
    // else, and a warning analyzer must not flag a filter that will bind.
    static bool PolicyName(string clrName, string name)
        => (name.IndexOf('_') >= 0 || name.IndexOf('-') >= 0)
           && string.Equals(clrName, name.Replace("_", "").Replace("-", ""), System.StringComparison.OrdinalIgnoreCase);

    static bool JsonName(IPropertySymbol property, string name)
        => property.GetAttributes().Any(a =>
            a.AttributeClass?.ToDisplayString() == "System.Text.Json.Serialization.JsonPropertyNameAttribute"
            && a.ConstructorArguments.Length == 1
            && a.ConstructorArguments[0].Value is string json
            && string.Equals(json, name, System.StringComparison.OrdinalIgnoreCase));

    // ── lexer (mirrors FilterExpressionParser.Lexer, typed grammar) ─────────

    enum TokenKind { Identifier, String, Number, Operator, LParen, RParen, Comma, Placeholder }

    readonly struct Token
    {
        public Token(TokenKind kind, string text, int position)
        {
            this.Kind = kind;
            this.Text = text;
            this.Position = position;
        }

        public TokenKind Kind { get; }
        public string Text { get; }
        public int Position { get; }
    }

    sealed class FilterSyntaxException : System.Exception
    {
        public FilterSyntaxException(string message, int position) : base(message) => this.Position = position;
        public int Position { get; }
    }

    static List<Token> Tokenize(string input)
    {
        var tokens = new List<Token>();
        var i = 0;
        while (i < input.Length)
        {
            var c = input[i];
            if (c == Placeholder)
            {
                var start = i++;
                while (i < input.Length && input[i] != Placeholder)
                    i++;
                if (i >= input.Length)
                    throw new FilterSyntaxException("Malformed interpolation placeholder", start);
                i++;
                tokens.Add(new Token(TokenKind.Placeholder, "", start));
            }
            else if (char.IsWhiteSpace(c))
            {
                i++;
            }
            else if (c is '(' or ')' or ',')
            {
                tokens.Add(new Token(c == '(' ? TokenKind.LParen : c == ')' ? TokenKind.RParen : TokenKind.Comma, c.ToString(), i++));
            }
            else if (c is '\'' or '"')
            {
                var start = i++;
                var closed = false;
                while (i < input.Length)
                {
                    if (input[i] == c)
                    {
                        if (i + 1 < input.Length && input[i + 1] == c)
                        {
                            i += 2;
                        }
                        else
                        {
                            i++;
                            closed = true;
                            break;
                        }
                    }
                    else
                    {
                        i++;
                    }
                }
                if (!closed)
                    throw new FilterSyntaxException("Unterminated string literal", start);
                tokens.Add(new Token(TokenKind.String, input.Substring(start, i - start), start));
            }
            else if (c is '=' or '!' or '<' or '>')
            {
                var next = i + 1 < input.Length ? input[i + 1] : '\0';
                var two = c == '=' && next == '=' || c == '!' && next == '=' || c == '<' && next is '>' or '=' || c == '>' && next == '=';
                if (c == '!' && !two)
                    throw new FilterSyntaxException("Invalid operator starting with '!'", i);
                var length = two ? 2 : 1;
                tokens.Add(new Token(TokenKind.Operator, input.Substring(i, length), i));
                i += length;
            }
            else if (char.IsDigit(c) || c == '-' && i + 1 < input.Length && char.IsDigit(input[i + 1]))
            {
                var start = i++;
                while (i < input.Length && (char.IsDigit(input[i]) || input[i] is '.' or 'e' or 'E' or '+' or '-'))
                {
                    if (input[i] is '+' or '-' && input[i - 1] is not ('e' or 'E'))
                        break;
                    i++;
                }
                tokens.Add(new Token(TokenKind.Number, input.Substring(start, i - start), start));
            }
            else if (char.IsLetter(c) || c == '_')
            {
                var start = i;
                while (i < input.Length && (char.IsLetterOrDigit(input[i]) || input[i] is '_' or '.'))
                    i++;
                tokens.Add(new Token(TokenKind.Identifier, input.Substring(start, i - start), start));
            }
            else
            {
                throw new FilterSyntaxException($"Unexpected character '{c}'", i);
            }
        }
        return tokens;
    }
}
