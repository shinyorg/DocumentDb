using Shiny.DocumentDb.Tests.Fixtures;

namespace Shiny.DocumentDb.Tests;

/// <summary>A document whose scalar properties need type-faithful pushdown: dates, an enum, numbers, a nullable string.</summary>
public class PushdownDoc
{
    public string Id { get; set; } = "";
    public DateTime When { get; set; }
    public DateTimeOffset At { get; set; }
    public DateOnly Day { get; set; }
    public Priority Level { get; set; }
    public string? Label { get; set; }
    public int Count { get; set; }
    public double Score { get; set; }
}
