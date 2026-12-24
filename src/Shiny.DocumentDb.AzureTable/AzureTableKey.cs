using System.Globalization;
using System.Text;

namespace Shiny.DocumentDb.AzureTable;

/// <summary>
/// Maps a document id to the RowKey it is stored under. Azure Table rejects <c>/</c>, <c>\</c>, <c>#</c>, <c>?</c> and
/// control characters in a key, so an id containing any of them is stored as <see cref="Marker"/> followed by the id
/// with those characters (and <c>%</c>) percent-escaped. Every other id is stored verbatim — so the keys of existing
/// data never change — except one that itself starts with <see cref="Marker"/>, which is escaped too so the mapping
/// stays reversible.
/// </summary>
internal static class AzureTableKey
{
    public const string Marker = "~e:";

    public static string Encode(string id)
    {
        if (!id.StartsWith(Marker, StringComparison.Ordinal) && !id.Any(IsForbidden))
            return id;

        var sb = new StringBuilder(Marker, id.Length + 16);
        foreach (var c in id)
        {
            if (IsForbidden(c) || c == '%')
                sb.Append('%').Append(((int)c).ToString("X2", CultureInfo.InvariantCulture));
            else
                sb.Append(c);
        }
        return sb.ToString();
    }

    public static string Decode(string rowKey)
    {
        if (!rowKey.StartsWith(Marker, StringComparison.Ordinal))
            return rowKey;

        var sb = new StringBuilder(rowKey.Length);
        var i = Marker.Length;
        while (i < rowKey.Length)
        {
            var code = 0;
            var escaped = rowKey[i] == '%'
                && i + 2 < rowKey.Length
                && int.TryParse(rowKey.AsSpan(i + 1, 2), NumberStyles.HexNumber, CultureInfo.InvariantCulture, out code);
            if (escaped)
            {
                sb.Append((char)code);
                i += 3;
            }
            else
            {
                sb.Append(rowKey[i]);
                i++;
            }
        }
        return sb.ToString();
    }

    static bool IsForbidden(char c)
        => c is '/' or '\\' or '#' or '?' || c <= '\u001F' || (c >= '\u007F' && c <= '\u009F');
}
