using System.Text;

namespace Shiny.DocumentDb.AzureTable;

/// <summary>
/// One-pass rewrite of a raw query condition: whole-word identifiers found in a map are renamed, and <c>@name</c>
/// parameter tokens are replaced with pre-rendered literals. Quoted literals are copied verbatim (never rewritten),
/// substituted literals are never rescanned, and a parameter token is matched by its full name — so <c>@id</c>
/// cannot corrupt <c>@idx</c>.
/// </summary>
static class QueryTextRewriter
{
    /// <param name="text">The condition.</param>
    /// <param name="identifiers">Bare identifier → replacement.</param>
    /// <param name="literals">Parameter name (without <c>@</c>) → literal text.</param>
    /// <param name="literalQuote">The string-literal quote; a doubled quote inside is an escaped quote.</param>
    /// <param name="identifierQuote">The quoted-identifier quote, or <c>'\0'</c> when the dialect has none.</param>
    public static string Rewrite(
        string text,
        IReadOnlyDictionary<string, string> identifiers,
        IReadOnlyDictionary<string, string> literals,
        char literalQuote,
        char identifierQuote)
    {
        var sb = new StringBuilder(text.Length + 16);
        var i = 0;
        while (i < text.Length)
        {
            var c = text[i];
            if (c == literalQuote)
            {
                var end = ClosingQuote(text, i, literalQuote);
                sb.Append(text, i, end - i);
                i = end;
            }
            else if (identifierQuote != '\0' && c == identifierQuote)
            {
                var end = ClosingQuote(text, i, identifierQuote);
                var inner = text.Substring(i + 1, Math.Max(0, end - i - 2));
                sb.Append(identifierQuote)
                    .Append(identifiers.TryGetValue(inner, out var renamedQuoted) ? renamedQuoted : inner)
                    .Append(identifierQuote);
                i = end;
            }
            else if (c == '@' && i + 1 < text.Length && IsWordChar(text[i + 1]))
            {
                var end = WordEnd(text, i + 1);
                var name = text.Substring(i + 1, end - i - 1);
                sb.Append(literals.TryGetValue(name, out var literal) ? literal : text.Substring(i, end - i));
                i = end;
            }
            else if (IsWordChar(c))
            {
                var end = WordEnd(text, i);
                var word = text.Substring(i, end - i);
                var renamed = !char.IsDigit(word[0]) && identifiers.TryGetValue(word, out var r) ? r : word;
                sb.Append(renamed);
                i = end;
            }
            else
            {
                sb.Append(c);
                i++;
            }
        }
        return sb.ToString();
    }

    static bool IsWordChar(char c) => char.IsLetterOrDigit(c) || c == '_';

    static int WordEnd(string text, int start)
    {
        var end = start;
        while (end < text.Length && IsWordChar(text[end]))
            end++;
        return end;
    }

    // Index just past the quote closing the one at `start`; a doubled quote is an escape. An unterminated quote runs
    // to the end of the text.
    static int ClosingQuote(string text, int start, char quote)
    {
        var i = start + 1;
        while (i < text.Length)
        {
            if (text[i] != quote)
            {
                i++;
            }
            else if (i + 1 < text.Length && text[i + 1] == quote)
            {
                i += 2;
            }
            else
            {
                return i + 1;
            }
        }
        return text.Length;
    }
}
