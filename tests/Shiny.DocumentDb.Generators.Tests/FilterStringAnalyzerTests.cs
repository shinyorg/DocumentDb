using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Xunit;

namespace Shiny.DocumentDb.Generators.Tests;

public class FilterStringAnalyzerTests
{
    const string Models = """
        using System.Collections.Generic;
        using System.Text.Json.Serialization;
        using Shiny.DocumentDb;

        namespace Sample;

        public class Address { public string City { get; set; } = ""; }
        public class BaseDoc { public string Id { get; set; } = ""; }
        public class User : BaseDoc
        {
            public string Name { get; set; } = "";
            public string FirstName { get; set; } = "";
            public int Age { get; set; }
            public int? Score { get; set; }
            [JsonPropertyName("mail")] public string? Email { get; set; }
            public Address Home { get; set; } = new();
            public List<string> Tags { get; set; } = new();
            public object? Extra { get; set; }
        }

        public static class Queries
        {
            public static void Run(IDocumentQuery<User> q, int age, string name)
            {
        """;

    const string End = """
            }
        }
        """;

    static ImmutableArray<Diagnostic> Analyze(string body)
    {
        var tree = CSharpSyntaxTree.ParseText(Models + body + End);
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Where(p => p.Length > 0 && File.Exists(p))
            .Select(p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .ToList();
        var compilation = CSharpCompilation.Create("AnalyzerTest", [tree], references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var errors = compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        Assert.Empty(errors);

        return compilation
            .WithAnalyzers([new FilterStringAnalyzer()])
            .GetAnalyzerDiagnosticsAsync().GetAwaiter().GetResult();
    }

    static string Flagged(Diagnostic d) => d.Location.SourceTree!.ToString().Substring(d.Location.SourceSpan.Start, d.Location.SourceSpan.Length);

    [Fact]
    public void Valid_filters_report_nothing()
    {
        var diagnostics = Analyze("""
            q.Where("age >= 21 and NAME != 'x' and mail is not null and email == 'a' and home.city == 'Paris' and id in ('a', 'b')");
            q.Where("lower(name) == 'bob' or contains(name, 'o') or score is null or year(name) > 1 or extra.whatever == 1");
            q.Where($"age >= {age} and name == {name} and not (home.City == {name})");
            q.Where("name == '{not a field}' and name == 'or age'");
            var f = CompiledFilter.Create<User, int, string>("age >= {0} and (name == {1} or mail == {1})");
            var g = CompiledFilter.Create((User u, int a) => u.Age > a);
            """);
        Assert.Empty(diagnostics);
    }

    [Fact]
    public void Unknown_field_is_reported_on_the_field()
    {
        var diagnostics = Analyze("""q.Where("age >= 21 and nmae == 'bob'");""");
        var d = Assert.Single(diagnostics);
        Assert.Equal("DDB010", d.Id);
        Assert.Equal("nmae", Flagged(d));
        Assert.Contains("'nmae' is not a property of 'User'", d.GetMessage());
    }

    [Fact]
    public void Unknown_nested_segment_names_the_type_it_was_looked_up_on()
    {
        var d = Assert.Single(Analyze("""q.Where("home.town == 'Paris'");"""));
        Assert.Equal("DDB010", d.Id);
        Assert.Contains("'town' is not a property of 'Address'", d.GetMessage());
    }

    [Fact]
    public void Interpolated_and_compiled_string_filters_are_checked()
    {
        var diagnostics = Analyze("""
            q.Where($"agee >= {age}");
            var f = CompiledFilter.Create<User, int>("aeg >= {0}");
            """);
        Assert.Equal(2, diagnostics.Length);
        Assert.All(diagnostics, d => Assert.Equal("DDB010", d.Id));
        Assert.Contains(diagnostics, d => d.GetMessage().Contains("'agee'"));
        Assert.Contains(diagnostics, d => d.GetMessage().Contains("'aeg'"));
    }

    [Fact]
    public void Syntax_errors_and_unknown_functions_are_reported()
    {
        var diagnostics = Analyze("""
            q.Where("name == 'open");
            q.Where("age # 3");
            q.Where("shout(name) == 'X'");
            """).OrderBy(d => d.Location.SourceSpan.Start).ToArray();

        Assert.Equal(["DDB011", "DDB011", "DDB012"], diagnostics.Select(d => d.Id));
        Assert.Contains("Unterminated string literal", diagnostics[0].GetMessage());
        Assert.Contains("'#'", diagnostics[1].GetMessage());
        Assert.Equal("shout", Flagged(diagnostics[2]));
    }

    [Fact]
    public void Compiled_filter_placeholder_past_its_arity_is_reported()
    {
        var d = Assert.Single(Analyze("""var f = CompiledFilter.Create<User, int>("age >= {0} and name == {1}");"""));
        Assert.Equal("DDB013", d.Id);
        Assert.Contains("{1}", d.GetMessage());
    }

    [Fact]
    public void Filters_built_at_run_time_are_not_checked()
    {
        Assert.Empty(Analyze("""
            var dynamic = "nope == " + age;
            q.Where(dynamic);
            """));
    }

    [Fact]
    public void Placeholder_index_that_overflows_an_int_is_out_of_range_not_an_analyzer_crash()
    {
        var diagnostics = Analyze("""var f = CompiledFilter.Create<User, int>("age >= {99999999999}");""");

        Assert.DoesNotContain(diagnostics, d => d.Id == "AD0001");
        var d = Assert.Single(diagnostics);
        Assert.Equal("DDB013", d.Id);
        Assert.Contains("{99999999999}", d.GetMessage());
    }

    [Fact]
    public void Names_rewritten_by_a_naming_policy_are_not_flagged()
    {
        // SnakeCaseLower / SnakeCaseUpper JSON names of FirstName bind at run time.
        Assert.Empty(Analyze("""
            q.Where("first_name == 'a'");
            q.Where("FIRST_NAME == 'a' and home.city == 'b'");
            """));

        // Separators alone don't make an unknown name valid.
        var d = Assert.Single(Analyze("""q.Where("last_name == 'a'");"""));
        Assert.Equal("DDB010", d.Id);
    }

    [Fact]
    public void First_and_Single_string_shorthands_are_checked()
    {
        var diagnostics = Analyze("""
            _ = q.First("nope == 1");
            _ = q.FirstOrDefault("Age > 1");
            _ = q.Single("missing == 1");
            _ = q.SingleOrDefault("alsoMissing == 1");
            """);

        Assert.Equal(["nope", "missing", "alsoMissing"], diagnostics.Select(d => d.GetMessage().Split('\'')[1]).ToArray());
        Assert.All(diagnostics, d => Assert.Equal("DDB010", d.Id));
    }
}
