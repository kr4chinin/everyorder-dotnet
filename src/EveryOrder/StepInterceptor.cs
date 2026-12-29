using System.Data.Common;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Npgsql;

namespace EveryOrder;

/// <summary>
/// Makes every query, COMMIT and ROLLBACK of a <c>DbContext</c> a step of the search. Add it with <c>UseEveryOrder</c>.
/// Outside a run it does nothing.
/// </summary>
public sealed class StepInterceptor : DbCommandInterceptor, IDbTransactionInterceptor, IDbConnectionInterceptor
{
    private readonly Catalog _catalog;

    private StepInterceptor(Catalog catalog) => _catalog = catalog;

    /// <summary>Reads the tables, keys and triggers of the database. Call it after the schema is created.</summary>
    public static async Task<StepInterceptor> CreateAsync(string connectionString, CancellationToken ct = default) =>
        new(await Catalog.LoadAsync(connectionString, ct).ConfigureAwait(false));

    private async Task CommandAsync(DbCommand command, CancellationToken ct)
    {
        if (Actor.Current is not { } attempt) return;
        if (System.Transactions.Transaction.Current is not null)
            throw attempt.Actor.World.Stop(new EngineException($"{attempt.Actor.Name}: TransactionScope is not supported. Use BeginTransactionAsync."));
        var footprint = _catalog.Touches(command.CommandText);
        if (Catalog.TakesSessionLock(command.CommandText)) attempt.HoldsSession = true;
        if (command.Transaction is { } current && Find(attempt, current) is var transaction)
        {
            if (command.CommandText.Contains("ISOLATION LEVEL", StringComparison.OrdinalIgnoreCase)) transaction.Snapshot = true;
            if (transaction is { Snapshot: true, SnapshotTaken: false })
            {
                transaction.SnapshotTaken = Catalog.TakesSnapshot(command.CommandText);
                footprint.Writes.Add(Catalog.Everything); // The snapshot fixes the state of every table.
            }
            transaction.Touched.Add(footprint);
        }
        await attempt.BeginAsync(StepKind.Query, command.CommandText, footprint, false, (NpgsqlConnection)command.Connection!, ct).ConfigureAwait(false);
    }

    internal static async Task FinishAsync(string label, DbTransaction transaction, CancellationToken ct)
    {
        if (Actor.Current is not { } attempt) return;
        var open = Find(attempt, transaction);
        await attempt.BeginAsync(StepKind.Query, label, open.Release(), false, (NpgsqlConnection)transaction.Connection!, ct).ConfigureAwait(false);
        if (!label.StartsWith("ROLLBACK TO", StringComparison.Ordinal)) open.Finished = true;
    }

    internal static OpenTransaction Find(Attempt attempt, DbTransaction transaction)
    {
        var known = attempt.Transactions.Find(t => !t.Replaced && ReferenceEquals(t.Transaction, transaction));
        if (known is null) attempt.Transactions.Add(known = new OpenTransaction(transaction));
        return known;
    }

    // A crash leaves the code at its step forever. Synchronous code would keep a thread there.
    internal static void Synchronous()
    {
        if (Actor.Current is { } attempt)
            throw attempt.Actor.World.Stop(new EngineException($"{attempt.Actor.Name}: synchronous queries are not supported. Use the async methods of EF Core, and await using for a transaction."));
    }

    internal static void End() => Actor.Current?.End();

    public override InterceptionResult<DbDataReader> ReaderExecuting(DbCommand c, CommandEventData e, InterceptionResult<DbDataReader> r)
    { Synchronous(); return r; }
    public override InterceptionResult<object> ScalarExecuting(DbCommand c, CommandEventData e, InterceptionResult<object> r)
    { Synchronous(); return r; }
    public override InterceptionResult<int> NonQueryExecuting(DbCommand c, CommandEventData e, InterceptionResult<int> r)
    { Synchronous(); return r; }
    public override async ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand c, CommandEventData e, InterceptionResult<DbDataReader> r, CancellationToken ct = default)
    { await CommandAsync(c, ct).ConfigureAwait(false); return r; }
    public override async ValueTask<InterceptionResult<object>> ScalarExecutingAsync(DbCommand c, CommandEventData e, InterceptionResult<object> r, CancellationToken ct = default)
    { await CommandAsync(c, ct).ConfigureAwait(false); return r; }
    public override async ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(DbCommand c, CommandEventData e, InterceptionResult<int> r, CancellationToken ct = default)
    { await CommandAsync(c, ct).ConfigureAwait(false); return r; }

    public override DbDataReader ReaderExecuted(DbCommand c, CommandExecutedEventData e, DbDataReader r) { End(); return r; }
    public override object? ScalarExecuted(DbCommand c, CommandExecutedEventData e, object? r) { End(); return r; }
    public override int NonQueryExecuted(DbCommand c, CommandExecutedEventData e, int r) { End(); return r; }
    public override ValueTask<DbDataReader> ReaderExecutedAsync(DbCommand c, CommandExecutedEventData e, DbDataReader r, CancellationToken ct = default) { Actor.Current?.StartReading(); End(); return new(r); }
    public override InterceptionResult DataReaderDisposing(DbCommand c, DataReaderDisposingEventData e, InterceptionResult r)
    { if (c.Connection is NpgsqlConnection connection) Actor.Current?.StopReading(connection); return r; }
    public override ValueTask<object?> ScalarExecutedAsync(DbCommand c, CommandExecutedEventData e, object? r, CancellationToken ct = default) { End(); return new(r); }
    public override ValueTask<int> NonQueryExecutedAsync(DbCommand c, CommandExecutedEventData e, int r, CancellationToken ct = default) { End(); return new(r); }
    public override void CommandFailed(DbCommand c, CommandErrorEventData e) => End();
    public override void CommandCanceled(DbCommand c, CommandEndEventData e) => End();
    public override Task CommandFailedAsync(DbCommand c, CommandErrorEventData e, CancellationToken ct = default) { End(); return Task.CompletedTask; }
    public override Task CommandCanceledAsync(DbCommand c, CommandEndEventData e, CancellationToken ct = default) { End(); return Task.CompletedTask; }

    public void ConnectionOpened(DbConnection c, ConnectionEndEventData e) => Actor.Current?.Own((NpgsqlConnection)c);
    public Task ConnectionOpenedAsync(DbConnection c, ConnectionEndEventData e, CancellationToken ct = default) { Actor.Current?.Own((NpgsqlConnection)c); return Task.CompletedTask; }
    public void ConnectionFailed(DbConnection c, ConnectionErrorEventData e) => Failed(e.Exception);
    public Task ConnectionFailedAsync(DbConnection c, ConnectionErrorEventData e, CancellationToken ct = default) { if (e.Exception is not OperationCanceledException) Failed(e.Exception); return Task.CompletedTask; }

    // An order that failed for lack of connections says nothing about the code under test.
    private static void Failed(Exception error)
    {
        if (Actor.Current is { } attempt)
            attempt.Actor.World.Stop(new EngineException($"{attempt.Actor.Name}: could not open a connection. Each participant needs its own, so check Maximum Pool Size. {error.Message}", error));
    }

    public InterceptionResult ConnectionClosing(DbConnection c, ConnectionEventData e, InterceptionResult r) { Actor.Current?.Disown((NpgsqlConnection)c); return r; }
    public ValueTask<InterceptionResult> ConnectionClosingAsync(DbConnection c, ConnectionEventData e, InterceptionResult r) => new(ConnectionClosing(c, e, r));
    public InterceptionResult ConnectionDisposing(DbConnection c, ConnectionEventData e, InterceptionResult r) => ConnectionClosing(c, e, r);
    public ValueTask<InterceptionResult> ConnectionDisposingAsync(DbConnection c, ConnectionEventData e, InterceptionResult r) => new(ConnectionClosing(c, e, r));

    private static DbTransaction Started(DbTransaction t, bool fresh)
    {
        if (Actor.Current is not { } attempt) return t;
        if (fresh) foreach (var old in attempt.Transactions.Where(o => ReferenceEquals(o.Transaction, t))) old.Replaced = true;
        Find(attempt, t);
        if (t.Connection is NpgsqlConnection connection) attempt.Own(connection);
        return t;
    }

    public DbTransaction TransactionStarted(DbConnection c, TransactionEndEventData e, DbTransaction r) => Started(r, fresh: true);
    public ValueTask<DbTransaction> TransactionStartedAsync(DbConnection c, TransactionEndEventData e, DbTransaction r, CancellationToken ct = default) => new(Started(r, fresh: true));
    public DbTransaction TransactionUsed(DbConnection c, TransactionEventData e, DbTransaction r) => Started(r, fresh: false);
    public ValueTask<DbTransaction> TransactionUsedAsync(DbConnection c, TransactionEventData e, DbTransaction r, CancellationToken ct = default) => new(Started(r, fresh: false));

    // Going back to a savepoint frees the locks taken after it.
    public InterceptionResult RollingBackToSavepoint(DbTransaction t, TransactionEventData e, InterceptionResult r)
    { Synchronous(); return r; }
    public async ValueTask<InterceptionResult> RollingBackToSavepointAsync(DbTransaction t, TransactionEventData e, InterceptionResult r, CancellationToken ct = default)
    { await FinishAsync("ROLLBACK TO SAVEPOINT", t, ct).ConfigureAwait(false); return r; }
    public void RolledBackToSavepoint(DbTransaction t, TransactionEventData e) => End();
    public Task RolledBackToSavepointAsync(DbTransaction t, TransactionEventData e, CancellationToken ct = default) { End(); return Task.CompletedTask; }

    public InterceptionResult TransactionCommitting(DbTransaction t, TransactionEventData e, InterceptionResult r)
    { Synchronous(); return r; }
    public async ValueTask<InterceptionResult> TransactionCommittingAsync(DbTransaction t, TransactionEventData e, InterceptionResult r, CancellationToken ct = default)
    { await FinishAsync("COMMIT", t, ct).ConfigureAwait(false); return r; }
    public InterceptionResult TransactionRollingBack(DbTransaction t, TransactionEventData e, InterceptionResult r)
    { Synchronous(); return r; }
    public async ValueTask<InterceptionResult> TransactionRollingBackAsync(DbTransaction t, TransactionEventData e, InterceptionResult r, CancellationToken ct = default)
    { await FinishAsync("ROLLBACK", t, ct).ConfigureAwait(false); return r; }
    public void TransactionCommitted(DbTransaction t, TransactionEndEventData e) => End();
    public void TransactionRolledBack(DbTransaction t, TransactionEndEventData e) => End();
    public void TransactionFailed(DbTransaction t, TransactionErrorEventData e) => End();
    public Task TransactionCommittedAsync(DbTransaction t, TransactionEndEventData e, CancellationToken ct = default) { End(); return Task.CompletedTask; }
    public Task TransactionRolledBackAsync(DbTransaction t, TransactionEndEventData e, CancellationToken ct = default) { End(); return Task.CompletedTask; }
    public Task TransactionFailedAsync(DbTransaction t, TransactionErrorEventData e, CancellationToken ct = default) { End(); return Task.CompletedTask; }
}
