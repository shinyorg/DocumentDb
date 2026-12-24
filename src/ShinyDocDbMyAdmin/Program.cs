using ShinyDocDbMyAdmin.Components;
using ShinyDocDbMyAdmin.Services;

// ContentRootPath, not the current directory: this ships as a .NET tool, so it is launched from
// wherever the caller happens to be standing. Left at the default, wwwroot never resolves and every
// static asset is served as an empty 200.
var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});

// One SQLite engine per process: SQLite3 Multiple Ciphers, which opens plain and encrypted files alike.
// Pinned before anything opens a connection (the profile store is itself a SQLite database).
Shiny.DocumentDb.Sqlite.SqlCipher.SqlCipherEngine.Init();

// Demo mode is settled before anything is registered, because it decides what gets registered at
// all - and because the sample has to exist on disk before ProvidedConnections reads the
// configuration that points at it.
var demoMode = DemoMode.IsEnabledIn(builder.Configuration);
if (demoMode)
{
    using var startup = LoggerFactory.Create(logging => logging.AddConfiguration(builder.Configuration.GetSection("Logging")).AddConsole());
    var log = startup.CreateLogger("ShinyDocDbMyAdmin.Demo");

    var dataDirectory = new AppPaths(builder.Configuration).DataDirectory;
    var databasePath = Path.Combine(dataDirectory, DemoMode.DatabaseFileName);
    DemoDatabaseBuilder.EnsureCreated(databasePath, log);

    // Published through the existing host-provided-connection contract rather than a special case:
    // those are already un-editable and un-deletable in the UI, which is most of what demo mode
    // needs the connection to be. Everything downstream treats it as an ordinary connection.
    builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
    {
        [$"ConnectionStrings:{DemoMode.ConnectionName}"] = DemoMode.ConnectionStringFor(databasePath),
        [$"Shiny:DocumentDb:{DemoMode.ConnectionName}:Provider"] = "Sqlite",

        // Read-only twice over: this makes the UI say so rather than offering buttons that fail,
        // and the mount underneath it should be read-only too.
        ["ShinyDocDbMyAdmin:ReadOnly"] = "true",

        // DisableAi exists for exactly this deployment. Forcing it here means a demo instance cannot
        // be one forgotten setting away from inviting a stranger to paste their own API key in.
        [AiAvailability.DisableKey] = "true"
    });
}

builder.Services.AddRazorComponents()
    .AddInteractiveServerComponents();

builder.Services.Configure<Microsoft.AspNetCore.SignalR.HubOptions>(options =>
{
    // Uploads arrive over the circuit; the default 32 KB ceiling makes a large database file crawl.
    options.MaximumReceiveMessageSize = 1024 * 1024;
});

builder.Services.AddSingleton<DemoMode>();
builder.Services.AddSingleton<AppPaths>();
builder.Services.AddSingleton<SecretProtector>();
builder.Services.AddSingleton<ProvidedConnections>();
builder.Services.AddSingleton<ProvidedAiSettings>();
builder.Services.AddSingleton<ProfileStore>();
builder.Services.AddSingleton<ConnectionManager>();
builder.Services.AddSingleton<DocumentAdminService>();
builder.Services.AddSingleton<EncryptionKeyRing>();
builder.Services.AddSingleton<ImportExportService>();
builder.Services.AddSingleton<ConnectionTransferService>();
builder.Services.AddSingleton<DatabaseUploadService>();

// Per-circuit, so one browser tab's refresh notifications do not fan out to every other session.
builder.Services.AddScoped<UiEvents>();

// The assistant. AiAvailability is always registered - the pages need something to ask - but when
// the deployment has switched the feature off, nothing behind it is. A demo instance then cannot
// serve an assistant even if a page forgets to check: there is no client factory to resolve.
builder.Services.AddSingleton<AiAvailability>();
if (!builder.Configuration.GetValue(AiAvailability.DisableKey, false))
{
    builder.Services.AddSingleton<AiClientFactory>();
    builder.Services.AddSingleton<AiToolSurface>();

    // Per-circuit: the transcript is one browser tab's conversation and never leaves memory.
    builder.Services.AddScoped<AiChatSessionProvider>();
}

var app = builder.Build();

if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error", createScopeForErrors: true);
    app.UseHsts();
}

app.UseStatusCodePagesWithReExecute("/not-found", createScopeForStatusCodePages: true);
app.UseHttpsRedirection();

// See the FrameAncestors note further down. Setting the CSP directive through the render-mode option is
// only half of it - the interactive server render mode also emits the older `X-Frame-Options:
// SAMEORIGIN`, which has no allow-list form and would block the cross-origin embed on its own. It comes
// off only when a usable frame-ancestors list replaces it; CSP frame-ancestors takes precedence over
// X-Frame-Options in every current browser, so the embedders are still restricted to that list.
var frameAncestors = Program.FrameAncestorsPolicy(app.Configuration[Program.FrameAncestorsKey]);
if (!string.IsNullOrWhiteSpace(app.Configuration[Program.FrameAncestorsKey]) && frameAncestors is null)
{
    app.Logger.LogWarning(
        "{Key} is set but not usable ('any', '*' and malformed sources are refused); the UI keeps refusing to be framed.",
        Program.FrameAncestorsKey);
}

if (frameAncestors is not null)
{
    app.Use(async (context, next) =>
    {
        context.Response.OnStarting(() =>
        {
            context.Response.Headers.Remove("X-Frame-Options");
            return Task.CompletedTask;
        });

        await next();
    });
}

app.MapStaticAssets();
app.MapExportEndpoints();
app.MapBlobEndpoints();

// Blazor defends against clickjacking by default: the interactive server render mode emits
// `Content-Security-Policy: frame-ancestors 'self'` (and X-Frame-Options alongside it), so nothing
// can embed the UI. That is the right default for a tool that can read and write your databases.
//
// The Docker Desktop extension is the case that needs it relaxed - it renders the running app in an
// iframe inside its tab, which is a different origin. Opt in with `ShinyDocDbMyAdmin__FrameAncestors`:
// a list of CSP sources, separated by spaces or commas (commas because Docker Desktop's extension SDK
// refuses an argument containing a space). "Any embedder" is deliberately not expressible - see
// Program.FrameAncestorsPolicy.
app.MapRazorComponents<App>()
    .AddInteractiveServerRenderMode(options =>
    {
        if (frameAncestors is not null)
            options.ContentSecurityFrameAncestorsPolicy = frameAncestors;
    })
    .DisableAntiforgery();

app.Run();

public partial class Program
{
    /// <summary>
    /// Configuration key that relaxes the anti-clickjacking headers so the UI can be embedded. Set by
    /// the Docker Desktop extension; unset everywhere else.
    /// </summary>
    public const string FrameAncestorsKey = "ShinyDocDbMyAdmin:FrameAncestors";

    /// <summary>
    /// Turns a <see cref="FrameAncestorsKey"/> value into a CSP <c>frame-ancestors</c> source list, or null
    /// when it is not usable - in which case Blazor's default refusal stays in force.
    /// </summary>
    /// <remarks>
    /// Sources may be separated by spaces or commas. <c>self</c> and <c>none</c> may be written with or
    /// without their quotes. Each other source must be a scheme (<c>docker-desktop-extension:</c>) or a
    /// scheme plus host and optional port (<c>http://localhost:3000</c>). <c>*</c>, <c>any</c>, wildcard
    /// hosts, bare web schemes (<c>https:</c>) and anything carrying a quote or semicolon are refused outright: a page that can read and
    /// write your databases must never be frameable by whatever site you happen to have open.
    /// </remarks>
    public static string? FrameAncestorsPolicy(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;

        var sources = value.Split([' ', ',', '\t'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var normalised = sources.Select(NormaliseFrameSource).ToList();

        return normalised.Count == 0 || normalised.Any(s => s is null)
            ? null
            : string.Join(' ', normalised.Distinct(StringComparer.OrdinalIgnoreCase));
    }

    static string? NormaliseFrameSource(string source)
    {
        var bare = source.Trim('\'').ToLowerInvariant();
        if (bare is "self" or "none")
            return $"'{bare}'";

        // A bare web scheme ("https:") would admit every site on the internet - "any" by another name.
        var lowered = source.ToLowerInvariant();
        if (lowered is "http:" or "https:" or "ws:" or "wss:" or "data:" or "blob:")
            return null;

        return FrameSourcePattern().IsMatch(source) ? lowered : null;
    }

    [System.Text.RegularExpressions.GeneratedRegex(@"^[A-Za-z][A-Za-z0-9+.\-]*:(//[A-Za-z0-9.\-]+(:[0-9]{1,5})?)?$")]
    private static partial System.Text.RegularExpressions.Regex FrameSourcePattern();
}
