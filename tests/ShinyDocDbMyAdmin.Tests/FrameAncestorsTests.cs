namespace ShinyDocDbMyAdmin.Tests;

/// <summary>
/// The one relaxation of Blazor's anti-framing defaults - for the Docker Desktop tab - and the values it
/// must never turn into "anyone may frame this".
/// </summary>
public sealed class FrameAncestorsTests
{
    [Theory]
    [InlineData("docker-desktop-extension:", "docker-desktop-extension:")]
    [InlineData("docker-desktop-extension:,http://localhost:3000", "docker-desktop-extension: http://localhost:3000")]
    [InlineData("'self' file:", "'self' file:")]
    [InlineData("self", "'self'")]
    [InlineData("HTTP://LocalHost:3000", "http://localhost:3000")]
    public void UsableSources_BecomeACspList(string value, string expected)
        => Assert.Equal(expected, Program.FrameAncestorsPolicy(value));

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("any")]
    [InlineData("*")]
    [InlineData("https:")]
    [InlineData("http:")]
    [InlineData("data:")]
    [InlineData("https://*.example.com")]
    [InlineData("docker-desktop-extension:,*")]
    [InlineData("'self'; script-src *")]
    [InlineData("http://localhost:3000/path")]
    public void AnyOrMalformed_KeepsTheDefaultRefusal(string? value)
        => Assert.Null(Program.FrameAncestorsPolicy(value));
}
