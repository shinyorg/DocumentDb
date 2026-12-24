using Shiny.DocumentDb.Internal;

namespace Shiny.DocumentDb;

/// <summary>Default <see cref="IDocumentTransaction"/> — wraps an <see cref="ExplicitUnit"/> and notifies its
/// owning <see cref="DocumentSession"/> when it closes.</summary>
public sealed class DocumentTransaction : IDocumentTransaction
{
    readonly DocumentSession session;
    readonly ExplicitUnit unit;
    bool done;

    internal DocumentTransaction(DocumentSession session, ExplicitUnit unit)
    {
        this.session = session;
        this.unit = unit;
    }

    public bool IsActive => !this.done;

    // A failed commit or rollback (a cancelled token, a dropped connection, a deferred-constraint violation) still
    // ends the transaction: the unit is disposed — rolling back, closing the pinned connection and releasing the
    // shared-connection lock — and the session is told, so it can begin a new transaction rather than staying
    // pinned to a dead one.
    public async Task Commit(CancellationToken cancellationToken = default)
    {
        if (this.done) return;
        this.done = true;
        try
        {
            await this.unit.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await this.unit.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            this.session.OnTransactionClosed();
        }

        // Committed: run the interceptors' OnCommitted callbacks (a rolled-back unit never gets here).
        if (this.unit.Store is ICommitCallbackSink sink)
            await sink.RunCommitCallbacksAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task Rollback(CancellationToken cancellationToken = default)
    {
        if (this.done) return;
        this.done = true;
        try
        {
            await this.unit.RollbackAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await this.unit.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            this.session.OnTransactionClosed();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (this.done) return;
        this.done = true;
        try
        {
            await this.unit.DisposeAsync().ConfigureAwait(false);   // rolls back
        }
        finally
        {
            this.session.OnTransactionClosed();
        }
    }
}
