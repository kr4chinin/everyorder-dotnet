using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;

namespace EveryOrder;

public static class EveryOrderOptionsExtensions
{
    /// <summary>
    /// Makes every query, COMMIT and ROLLBACK of the context a step of the search, including the rollback of a transaction
    /// that is disposed without a commit. Outside a run it changes nothing.
    /// </summary>
    public static TBuilder UseEveryOrder<TBuilder>(this TBuilder options, StepInterceptor steps) where TBuilder : DbContextOptionsBuilder
    {
        options.AddInterceptors(steps);
        options.ReplaceService<IRelationalTransactionFactory, StepTransactionFactory>();
        return options;
    }
}

internal sealed class StepTransactionFactory(RelationalTransactionFactoryDependencies dependencies) : RelationalTransactionFactory(dependencies)
{
    public override RelationalTransaction Create(IRelationalConnection connection, DbTransaction transaction, Guid transactionId,
        IDiagnosticsLogger<DbLoggerCategory.Database.Transaction> logger, bool transactionOwned) =>
        new StepTransaction(connection, transaction, transactionId, logger, transactionOwned, Dependencies.SqlGenerationHelper);
}

/// <summary>EF Core has no interceptor for a dispose without a commit, although it rolls back and frees the locks.</summary>
internal sealed class StepTransaction(IRelationalConnection connection, DbTransaction transaction, Guid transactionId,
    IDiagnosticsLogger<DbLoggerCategory.Database.Transaction> logger, bool transactionOwned, ISqlGenerationHelper sql)
    : RelationalTransaction(connection, transaction, transactionId, logger, transactionOwned, sql)
{
    private readonly DbTransaction _transaction = transaction;
    private readonly bool _owned = transactionOwned;

    public override void Dispose()
    {
        if (Open) StepInterceptor.Synchronous();
        base.Dispose();
    }

    public override async ValueTask DisposeAsync()
    {
        if (!Open) { await base.DisposeAsync().ConfigureAwait(false); return; }
        await StepInterceptor.FinishAsync("ROLLBACK (dispose without commit)", _transaction, default).ConfigureAwait(false);
        try { await base.DisposeAsync().ConfigureAwait(false); }
        finally { StepInterceptor.End(); }
    }

    private bool Open => _owned && Actor.Current is { } attempt && attempt.Transactions.Any(t => ReferenceEquals(t.Transaction, _transaction) && t is { Finished: false, Ended: false });
}
