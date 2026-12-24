using Microsoft.Data.Sqlite;
using Shiny.DocumentDb.Internal;
using Shiny.DocumentDb.Internal.FullText;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.Tests;

/// <summary>
/// Regression: query terms kept punctuation the document tokenizer split on (so "e-mail", "U.S.", "don't"
/// and "hello, world" never matched), exact phrases ignored word order, and the tokenizers split words on
/// combining marks / decomposed accents and dropped supplementary-plane letters.
/// </summary>
public class FullTextTokenizationTests
{
    static bool Matches(string query, string text) => FtQueryEvaluator.Matches(LuceneQueryParser.Parse(query), text);

    [Theory]
    [InlineData("e-mail", "Send me an e-mail today")]
    [InlineData("U.S.", "Made in the U.S. of A")]
    [InlineData("don't", "I don't know")]
    [InlineData("\"hello, world\"", "they said hello, world again")]
    [InlineData("\"hello world\"", "hello, world")]
    [InlineData("e-ma*", "an e-mail")]
    public void PunctuatedQueryTerms_MatchTokenizedDocuments(string query, string text)
        => Assert.True(Matches(query, text));

    [Fact]
    public void PunctuatedTerm_ParsesToPhraseOfWords()
    {
        var phrase = Assert.IsType<FtPhrase>(LuceneQueryParser.Parse("e-mail").Root);
        Assert.Equal(new[] { "e", "mail" }, phrase.Terms);
    }

    [Fact]
    public void PunctuatedTerm_RequiresAdjacency()
        => Assert.False(Matches("e-mail", "mail for e"));

    [Theory]
    [InlineData("\"quick brown\"", "the quick brown fox", true)]
    [InlineData("\"quick brown\"", "the brown quick fox", false)]
    [InlineData("\"quick brown\"", "quick red brown", false)]
    [InlineData("\"a a\"", "a b", false)]
    [InlineData("\"a a\"", "b a a", true)]
    public void ExactPhrase_RequiresConsecutiveInOrderWords(string query, string text, bool expected)
        => Assert.Equal(expected, Matches(query, text));

    [Fact]
    public void Proximity_CountsRepeatedWords()
    {
        Assert.False(Matches("\"a a\"~2", "a b c"));
        Assert.True(Matches("\"a a\"~2", "a b a"));
    }

    [Fact]
    public void Tokenizer_HandlesCombiningMarksAndSurrogates()
    {
        // Decomposed é composes to the same token as the precomposed one.
        Assert.Equal(new[] { "café" }, FtTokenizer.Tokenize("cafe\u0301"));
        Assert.Equal(FtTokenizer.Tokenize("café"), FtTokenizer.Tokenize("cafe\u0301"));

        // Devanagari vowel signs (Mc/Mn) are part of the word.
        Assert.Equal(new[] { "हिन्दी" }, FtTokenizer.Tokenize("हिन्दी"));

        // Thai: combining vowels/tone marks don't split the run.
        Assert.Single(FtTokenizer.Tokenize("ภาษาไทย"));

        // Supplementary-plane letters (Deseret) are kept, not dropped.
        Assert.Equal(new[] { "𐐨𐐯" }, FtTokenizer.Tokenize("𐐀𐐇"));
    }

    [Fact]
    public void Evaluator_MatchesDecomposedAccentAgainstPrecomposed()
        => Assert.True(Matches("café", "un cafe\u0301 noir"));

    [Fact]
    public void InMemoryRanker_UsesSameTokenization()
    {
        var docs = new List<(string Document, string Text)> { ("a", "un cafe\u0301 noir"), ("b", "tea") };
        var hits = InMemoryFullTextSearch.Rank(docs, "café", 10);
        Assert.Equal("a", Assert.Single(hits).Document);
    }

    sealed class Note
    {
        public string Id { get; set; } = "";
        public string Body { get; set; } = "";
    }

    [Fact]
    public async Task Sqlite_PunctuatedTerm_PushesDownAsPhrase()
    {
        var cs = $"Data Source=ftpunct_{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        using var holdOpen = new SqliteConnection(cs);
        holdOpen.Open();
        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider(cs),
            TableName = $"t{Guid.NewGuid():N}"
        };
        opts.ConfigureDocument<Note>(cfg => cfg.MapFullTextProperty(n => n.Body));
        using var store = new DocumentStore(opts);

        await store.Insert(new Note { Id = "1", Body = "Send me an e-mail today" });
        await store.Insert(new Note { Id = "2", Body = "mail for e" });

        var hits = await store.Query<Note>().Where(n => DocumentFunctions.LuceneMatch(n.Body, "e-mail")).ToList();
        Assert.Equal("1", Assert.Single(hits).Id);
    }
}
