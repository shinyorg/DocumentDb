namespace ShinyDocDbMyAdmin.Services;

/// <summary>
/// The one gate every JSON path passes through before it reaches SQL.
/// </summary>
/// <remarks>
/// <para>
/// The providers' <c>JsonExtract</c>/<c>JsonNullCheck</c>/<c>JsonExtractNumeric</c> builders splice the
/// path straight into a string literal (<c>json_extract(Data, '$.{path}')</c>) because the library only
/// ever hands them paths it derived from CLR members. This tool hands them paths that came from a URL, an
/// AI tool call or a key somebody wrote into a document - so they are checked here, against an allow-list,
/// rather than escaped per dialect.
/// </para>
/// <para>
/// A safe path is one or more dot-separated segments, each made only of ASCII letters, digits, <c>_</c>,
/// <c>$</c> and <c>-</c>. ASCII on purpose: some code pages "best fit" Unicode look-alikes such as
/// U+02BC (a letter, by category) into a plain apostrophe. Quotes, backslashes, brackets, whitespace, semicolons and every other character
/// are refused - there is no escaping that is correct in all nine dialects, and a document key that needs
/// one is rare enough that "browse it in the raw JSON view" is the right answer.
/// </para>
/// </remarks>
public static class JsonPathGuard
{
    /// <summary>Long enough for any real path; short enough that nobody smuggles a payload through it.</summary>
    public const int MaxLength = 256;

    /// <summary>True when <paramref name="path"/> may be interpolated into SQL as a JSON path.</summary>
    public static bool IsSafe(string? path)
    {
        if (string.IsNullOrEmpty(path) || path.Length > MaxLength)
            return false;

        return path.Split('.').All(IsSafeSegment);
    }

    /// <summary>Returns <paramref name="path"/> unchanged when it is safe; throws otherwise.</summary>
    /// <exception cref="ArgumentException">The path contains anything but plain dotted segments.</exception>
    public static string Require(string? path, string? paramName = null)
    {
        if (!IsSafe(path))
            throw new ArgumentException(
                $"'{path}' is not a usable field path. Use dot-separated names made of ASCII letters, digits, '_', '$' or '-'.",
                paramName ?? nameof(path));

        return path!;
    }

    static bool IsSafeSegment(string segment)
        => segment.Length > 0 && segment.All(c => char.IsAsciiLetterOrDigit(c) || c is '_' or '$' or '-');
}
