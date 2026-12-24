using System.Globalization;
using System.Text;

namespace Shiny.DocumentDb.Internal.FullText;

/// <summary>
/// The single word tokenizer shared by the in-memory full-text paths (the Lucene evaluator, the TF-IDF
/// fallback ranker) and the Lucene query parser, so a query term is split exactly like the document text
/// it is matched against.
/// </summary>
/// <remarks>
/// Text is normalized to Unicode Form C (so a decomposed <c>"cafe\u0301"</c> equals <c>"café"</c>), then
/// enumerated by <see cref="Rune"/> (supplementary-plane letters are kept whole). A word is a run of
/// letters, digits and combining marks — marks are part of the word they attach to, so Devanagari / Thai
/// vowel signs and accents never split a word. Everything else (whitespace, punctuation such as
/// <c>- . ' ,</c>) separates words. Tokens are lower-cased invariantly; diacritics are preserved.
/// </remarks>
static class FtTokenizer
{
    public static List<string> Tokenize(string? text)
    {
        var tokens = new List<string>();
        if (string.IsNullOrEmpty(text))
            return tokens;

        var normalized = text.IsNormalized(NormalizationForm.FormC) ? text : text.Normalize(NormalizationForm.FormC);
        var current = new StringBuilder();
        foreach (var rune in normalized.EnumerateRunes())
        {
            if (IsWordRune(rune))
            {
                current.Append(rune.ToString());
            }
            else if (current.Length > 0)
            {
                tokens.Add(current.ToString().ToLowerInvariant());
                current.Clear();
            }
        }
        if (current.Length > 0)
            tokens.Add(current.ToString().ToLowerInvariant());
        return tokens;
    }

    static bool IsWordRune(Rune rune)
    {
        if (Rune.IsLetterOrDigit(rune))
            return true;

        var category = Rune.GetUnicodeCategory(rune);
        return category is UnicodeCategory.NonSpacingMark or UnicodeCategory.SpacingCombiningMark or UnicodeCategory.EnclosingMark;
    }
}
