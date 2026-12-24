using System.Collections.Concurrent;

namespace Shiny.DocumentDb.LiteDb;

// LiteDB 5 binds a transaction to the managed thread that called BeginTrans: every read and write that should join it,
// and the Commit / Rollback that ends it, must run on that same thread. An async unit of work hops threads at every
// await that completes asynchronously (an async interceptor, the caller's own I/O, ConfigureAwait(false)), so a unit
// gets its own dedicated thread: BeginTrans, every LiteDB call made by the unit's operations, and Commit / Rollback are
// all marshalled onto it. Outside a unit each operation's LiteDB work is a synchronous block that runs inline — any
// transaction it opens begins and ends on the one thread that runs the block.
public partial class LiteDbDocumentStore
{
    readonly AsyncLocal<LiteDbTransactionThread?> unitThread = new();

    // Runs a synchronous block of LiteDB work on the active unit's thread, or inline when no unit is open.
    Task<TResult> OnDbAsync<TResult>(Func<TResult> work)
    {
        var unit = this.unitThread.Value;
        return unit == null ? Task.FromResult(work()) : unit.Run(work);
    }

    Task OnDbAsync(Action work)
        => this.OnDbAsync(() =>
        {
            work();
            return true;
        });

    /// <summary>A dedicated thread that runs queued LiteDB work in order, so a unit's transaction stays on one thread.</summary>
    sealed class LiteDbTransactionThread : IDisposable
    {
        readonly BlockingCollection<Action> queue = new();
        readonly Thread thread;

        public LiteDbTransactionThread()
        {
            this.thread = new Thread(this.Pump)
            {
                IsBackground = true,
                Name = "Shiny.DocumentDb.LiteDb unit of work"
            };
            // UnsafeStart: the pump must not inherit the caller's AsyncLocals (it is not "inside" the unit itself).
            this.thread.UnsafeStart();
        }

        void Pump()
        {
            foreach (var work in this.queue.GetConsumingEnumerable())
                work();
        }

        public Task<TResult> Run<TResult>(Func<TResult> work)
        {
            if (Thread.CurrentThread == this.thread)
                return Task.FromResult(work());

            // Continuations run off the pump, so the caller's code after the await never occupies the unit's thread.
            // The work runs under the caller's ExecutionContext, so AsyncLocals it reads (the unit's change buffer,
            // an actor captured for temporal history) are the caller's.
            var tcs = new TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            var context = ExecutionContext.Capture();
            this.queue.Add(() =>
            {
                try
                {
                    var result = context == null ? work() : RunInContext(context, work);
                    tcs.SetResult(result);
                }
                catch (Exception ex)
                {
                    tcs.SetException(ex);
                }
            });
            return tcs.Task;
        }

        static TResult RunInContext<TResult>(ExecutionContext context, Func<TResult> work)
        {
            var result = default(TResult)!;
            ExecutionContext.Run(context, _ => result = work(), null);
            return result;
        }

        public void Dispose()
        {
            this.queue.CompleteAdding();
            this.thread.Join();
            this.queue.Dispose();
        }
    }
}
