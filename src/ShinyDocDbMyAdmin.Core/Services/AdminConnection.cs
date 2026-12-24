using System.Data.Common;
using ShinyDocDbMyAdmin.Models;
using ShinyDocDbMyAdmin.Providers;
using Shiny.DocumentDb;

namespace ShinyDocDbMyAdmin.Services;

/// <summary>
/// A live handle on one target database. Every operation opens and disposes its own connection -
/// the embedded engines (SQLite, SQLCipher) lock the file while a connection is open, and an admin
/// tool has no business holding that lock between clicks.
/// </summary>
/// <remarks>
/// Deliberately not <see cref="IDisposable"/>. It holds no connection between operations, and its gate is
/// a <see cref="SemaphoreSlim"/> whose wait handle is never asked for, so there is nothing unmanaged to
/// release - while disposing it would throw <see cref="ObjectDisposedException"/> at whichever operation
/// was still holding or waiting on it when the profile was edited and the cache entry evicted.
/// </remarks>
public sealed class AdminConnection(ResolvedProfile profile, IDatabaseProvider provider)
{
    readonly SemaphoreSlim gate = new(1, 1);

    public ResolvedProfile Profile { get; } = profile;
    public IDatabaseProvider Provider { get; } = provider;
    public ProviderDescriptor Descriptor { get; } = profile.Descriptor;

    public async Task<T> Execute<T>(Func<DbConnection, CancellationToken, Task<T>> work, CancellationToken ct = default)
    {
        await this.gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using var connection = this.Provider.CreateConnection();
            await connection.OpenAsync(ct).ConfigureAwait(false);
            await this.Provider.InitializeConnectionAsync(connection, ct).ConfigureAwait(false);
            return await work(connection, ct).ConfigureAwait(false);
        }
        finally
        {
            this.gate.Release();
        }
    }

    public Task Execute(Func<DbConnection, CancellationToken, Task> work, CancellationToken ct = default)
        => this.Execute<object?>(async (c, t) => { await work(c, t); return null; }, ct);

    /// <summary>Throws when the profile is marked read-only. Called at the top of every write path.</summary>
    public void AssertWritable()
    {
        if (this.Profile.ReadOnly)
            throw new InvalidOperationException($"Connection '{this.Profile.Name}' is marked read-only.");
    }
}

/// <summary>Caches one <see cref="AdminConnection"/> per profile and rebuilds it when the profile changes.</summary>
public sealed class ConnectionManager(ProfileStore profiles, ILogger<ConnectionManager> logger) : IDisposable
{
    readonly Dictionary<string, Entry> cache = new();
    readonly SemaphoreSlim gate = new(1, 1);

    sealed record Entry(AdminConnection Connection, string Fingerprint);

    public async Task<AdminConnection> Open(string profileId, CancellationToken ct = default)
    {
        var resolved = await profiles.ResolveById(profileId, ct)
                       ?? throw new InvalidOperationException($"Connection '{profileId}' no longer exists.");

        var fingerprint = Fingerprint(resolved);

        await this.gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (this.cache.TryGetValue(profileId, out var entry))
            {
                if (entry.Fingerprint == fingerprint)
                    return entry.Connection;

                // Dropped, not disposed: an operation already running on it finishes on the old handle.
                this.cache.Remove(profileId);
            }

            var provider = ProviderCatalog.Create(resolved.Provider, resolved.ConnectionString, resolved.Password, resolved.FilePath);
            var connection = new AdminConnection(resolved, provider);
            this.cache[profileId] = new Entry(connection, fingerprint);
            logger.LogInformation("Opened {Provider} connection '{Name}'", resolved.Provider, resolved.Name);
            return connection;
        }
        finally
        {
            this.gate.Release();
        }
    }

    /// <summary>
    /// Re-created whenever anything the cached handle carries changes - the provider inputs, and the
    /// security-relevant flags read off <see cref="AdminConnection.Profile"/> (read-only, the data-key
    /// ring) - so an edited or imported profile takes effect at once rather than at the next restart.
    /// </summary>
    static string Fingerprint(ResolvedProfile resolved)
        => string.Join('|',
            resolved.Provider,
            resolved.ConnectionString,
            resolved.Password,
            resolved.FilePath,
            resolved.ReadOnly,
            string.Join(',', resolved.Profile.EncryptionKeys.Select(k => $"{k.KeyId}={k.Key}")));

    /// <summary>
    /// Forgets the cached handle so the next <see cref="Open"/> rebuilds it. An operation already running
    /// on the old handle is left to finish - see <see cref="AdminConnection"/> for why nothing is disposed.
    /// </summary>
    public void Evict(string profileId)
    {
        this.gate.Wait();
        try
        {
            this.cache.Remove(profileId);
        }
        finally
        {
            this.gate.Release();
        }
    }

    public void Dispose()
    {
        this.cache.Clear();
        this.gate.Dispose();
    }
}
