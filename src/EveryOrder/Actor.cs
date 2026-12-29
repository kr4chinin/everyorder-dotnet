using System.Data;
using System.Data.Common;
using System.Diagnostics;
using Npgsql;

namespace EveryOrder;

/// <summary>What a step shares with others. Two steps that share nothing can be swapped without changing the result.</summary>
internal sealed class Footprint
{
    public HashSet<string> Reads { get; } = [];
    public HashSet<string> Writes { get; } = [];
    public void Add(Footprint other) { Reads.UnionWith(other.Reads); Writes.UnionWith(other.Writes); }
    /// <summary>All of it as writes.</summary>
    public Footprint Exclusive() { var all = new Footprint(); all.Writes.UnionWith(Reads); all.Writes.UnionWith(Writes); return all; }
}

/// <summary>A participant of a run. It makes one attempt at a time; a consumer makes a new one for each delivery.</summary>
internal sealed class Actor(World world, string name, Func<Actor, Task<string>> body)
{
    private static readonly AsyncLocal<Attempt?> CurrentAttempt = new();
    private int _late;

    public static Attempt? Current => CurrentAttempt.Value;
    public World World => world;
    public string Name => name;
    public bool CanCrash { get; init; } = true;
    public Actor? Parent { get; init; }
    public Attempt? Attempt { get; private set; }
    public volatile bool Finished;
    public Exception? EngineError { get; private set; }

    public string NextLateName(string call) => $"{name}/late-{call}-{++_late}";

    public void Start() => _ = Task.Run(async () =>
    {
        string result;
        try { result = await body(this).ConfigureAwait(false); }
        catch (Exception e) { EngineError = e; result = "engine error"; }
        world.Finished(this, result);
    });

    /// <summary>Returns null if a crash cut the attempt short.</summary>
    public async Task<string?> AttemptAsync(Func<Task<string>> run)
    {
        if (world.Stopping) return "stopped";
        var attempt = new Attempt(this);
        Attempt = attempt;
        var task = Task.Run(async () =>
        {
            CurrentAttempt.Value = attempt;
            return await run().ConfigureAwait(false);
        });
        await Task.WhenAny(task, attempt.Crashed).ConfigureAwait(false);
        if (attempt.Abandoned) return null;
        return await task.ConfigureAwait(false);
    }
}

/// <summary>One attempt. After a crash its code stays at the step it reached forever, and its connections are closed.</summary>
internal sealed class Attempt(Actor actor)
{
    private readonly Lock _gate = new();
    private readonly TaskCompletionSource _crashed = World.NewSignal();
    private readonly Dictionary<NpgsqlConnection, int> _sessions = [];
    private readonly SemaphoreSlim _ending = new(1, 1);
    private readonly HashSet<int> _reading = [];

    public Actor Actor => actor;
    public Task Crashed => _crashed.Task;
    public volatile bool Abandoned;
    public volatile PendingStep? Waiting;
    public volatile PendingStep? Running;
    public int Steps;

    /// <summary>
    /// The session of the last SQL step, or 0 if its connection has gone back to the pool, where another test can use it.
    /// It shows when SQL that bypasses EF Core waits for a lock.
    /// </summary>
    public volatile int LastProcessId;
    public readonly List<OpenTransaction> Transactions = [];

    /// <summary>Everything the attempt has touched. A crash can free any lock it took on the way.</summary>
    public readonly Footprint Touched = new();

    /// <summary>The session holds something that a rollback doesn't free, so a crash must close the real connection.</summary>
    public volatile bool HoldsSession;

    /// <summary>
    /// Remembers an open connection to close if the attempt is cut. Call it from the code that opened the connection.
    /// Ends with <see cref="Disown"/>: after that the pool can give the session, and even the connection object, to someone else.
    /// </summary>
    public int Own(NpgsqlConnection connection)
    {
        var process = connection.ProcessID;
        lock (_gate) if (!_sessions.TryAdd(connection, process)) return process;
        connection.StateChange += Changed;
        return process;
    }

    public void Disown(NpgsqlConnection connection)
    {
        lock (_gate)
        {
            if (!_sessions.Remove(connection, out var process)) return;
            if (LastProcessId == process) LastProcessId = 0;
            _reading.Remove(process);
        }
        connection.StateChange -= Changed;
    }

    /// <summary>The query has started, but its rows can still take time and wait for locks.</summary>
    public void StartReading()
    {
        if (Running?.ProcessId is { } process) lock (_gate) _reading.Add(process);
    }

    public void StopReading(NpgsqlConnection connection)
    {
        lock (_gate) if (_reading.Count == 0) return;
        _ending.Wait();
        try { lock (_gate) if (_sessions.TryGetValue(connection, out var process)) _reading.Remove(process); }
        finally { _ending.Release(); }
    }

    private void Changed(object sender, StateChangeEventArgs change)
    {
        if (change.CurrentState is ConnectionState.Closed or ConnectionState.Broken) Disown((NpgsqlConnection)sender);
    }

    /// <summary>
    /// Ends the queries that the attempt is running or reading, such as a long one when the time is up. <see cref="End"/> and <see cref="StopReading"/> wait for it,
    /// so the session can't go to someone else in the meantime.
    /// </summary>
    public async Task<IReadOnlyList<int>> TerminateAsync(NpgsqlConnection probe)
    {
        await _ending.WaitAsync().ConfigureAwait(false);
        try
        {
            int[] processes;
            lock (_gate) processes = Running?.ProcessId is { } running ? [.. _reading, running] : [.. _reading];
            var ended = new List<int>();
            if (processes.Length == 0) return ended;
            await using var command = new NpgsqlCommand("SELECT pid, pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = ANY($1) AND state = 'active'", probe) { Parameters = { new() { Value = processes } } };
            await using var reader = await command.ExecuteReaderAsync().ConfigureAwait(false);
            while (await reader.ReadAsync().ConfigureAwait(false)) ended.Add(reader.GetInt32(0));
            return ended;
        }
        finally { _ending.Release(); }
    }

    public async Task<Move> BeginAsync(StepKind kind, string label, Footprint footprint, bool canFail, NpgsqlConnection? connection, CancellationToken ct)
    {
        PendingStep step;
        int? process = connection is null || Abandoned ? null : Own(connection);
        lock (_gate)
        {
            if (!Abandoned)
            {
                if (Waiting is not null || Running is not null)
                    throw actor.World.Stop(new EngineException(
                        $"{actor.Name}: step '{label}' started before the previous one finished. Parallel queries inside one participant are not supported."));
                if (process is not null) LastProcessId = process.Value;
            }
            step = new PendingStep(kind, label, footprint, canFail, process);
            if (!Abandoned) Waiting = step;
        }
        if (Abandoned) await Task.Delay(Timeout.Infinite, CancellationToken.None).ConfigureAwait(false);
        actor.World.Signal();
        try
        {
            return await step.Turn.Task.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            bool abandoned;
            lock (_gate) { abandoned = Abandoned; if (Waiting == step) Waiting = null; if (Running == step) Running = null; }
            if (abandoned) await Task.Delay(Timeout.Infinite, CancellationToken.None).ConfigureAwait(false); // A dead process doesn't see the cancellation.
            actor.World.Signal();
            throw;
        }
    }

    public void Release(Move move)
    {
        PendingStep step;
        lock (_gate)
        {
            step = Waiting ?? throw new EngineException($"{actor.Name} is not waiting for a step.");
            Waiting = null;
            Running = step;
            step.Started = Stopwatch.GetTimestamp();
            Touched.Add(step.Footprint);
            Steps++;
        }
        step.Turn.TrySetResult(move);
    }

    public void End()
    {
        _ending.Wait();
        try { lock (_gate) Running = null; } finally { _ending.Release(); }
        actor.World.Signal();
    }

    /// <summary>
    /// Cuts the attempt: its code goes no further, and the server rolls its transactions back.
    /// Returns false if the code has left its step in the meantime, for example because it was cancelled.
    /// </summary>
    public async Task<bool> AbandonAsync(PendingStep step, NpgsqlConnection probe)
    {
        NpgsqlConnection[] connections;
        lock (_gate)
        {
            if (Waiting != step) return false;
            Abandoned = true;
            Waiting = null;
            connections = _sessions.Keys.ToArray();
        }
        try
        {
            // An ordinary close reads the rest of the rows first, and they can wait for someone else's lock.
            foreach (var process in await TerminateAsync(probe).ConfigureAwait(false)) await GoneAsync(process, probe).ConfigureAwait(false);
            foreach (var connection in connections)
            {
                int process;
                lock (_gate) if (!_sessions.TryGetValue(connection, out process)) continue;
                var holdsSession = HoldsSession || await HoldsLockAsync(process, probe).ConfigureAwait(false);
                try { await connection.CloseAsync().ConfigureAwait(false); }
                catch (Exception e) when (e is NpgsqlException or ObjectDisposedException or InvalidOperationException or IOException) { } // The session has just been ended.
                if (!holdsSession) continue;
                NpgsqlConnection.ClearPool(connection);
                await GoneAsync(process, probe).ConfigureAwait(false);
            }
        }
        finally { _crashed.TrySetResult(); }
        return true;
    }

    /// <summary>A lock of the session can be taken inside a database function, where the SQL text doesn't show it.</summary>
    private static async Task<bool> HoldsLockAsync(int process, NpgsqlConnection probe)
    {
        await using var command = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory')", probe) { Parameters = { new() { Value = process } } };
        return (bool)(await command.ExecuteScalarAsync().ConfigureAwait(false))!;
    }

    private static async Task GoneAsync(int process, NpgsqlConnection probe)
    {
        await using var command = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)", probe) { Parameters = { new() { Value = process } } };
        for (var i = 0; (bool)(await command.ExecuteScalarAsync().ConfigureAwait(false))!; i++)
        {
            if (i == 1000) throw new EngineException($"Postgres did not close session {process} of a crashed participant.");
            await Task.Delay(5).ConfigureAwait(false);
        }
    }
}

internal enum StepKind
{
    Query, Raw, Call, Point,
    /// <summary>Added by the engine, not by the code under test: the start of a participant or the ack of a message.</summary>
    Automatic,
}

internal sealed class PendingStep(StepKind kind, string label, Footprint footprint, bool canFail, int? processId)
{
    public string Label => label;

    /// <summary>Tells apart steps that look the same in the trace, such as a call and a cache write with one name.</summary>
    public string Identity { get; } = $"{kind}|{label.Length}:{label}|{canFail}|"
        + string.Join('|', footprint.Writes.Order(StringComparer.Ordinal)) + "||" + string.Join('|', footprint.Reads.Order(StringComparer.Ordinal));
    public Footprint Footprint => footprint;
    public bool CanFail => canFail;
    public int? ProcessId => processId;
    public bool Automatic => kind == StepKind.Automatic;
    public bool IsQuery => processId is not null && label is not ("COMMIT" or "ROLLBACK");
    public long Started;
    public TaskCompletionSource<Move> Turn { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>An open transaction of an attempt. Its end publishes the writes and frees the locks.</summary>
internal sealed class OpenTransaction(DbTransaction transaction)
{
    public DbTransaction Transaction => transaction;
    public Footprint Touched { get; } = new();
    public bool Snapshot { get; set; } = transaction.IsolationLevel is IsolationLevel.RepeatableRead or IsolationLevel.Serializable or IsolationLevel.Snapshot;
    public bool SnapshotTaken;

    /// <summary>Npgsql uses one object for all transactions of a connection. This one is over, the object lives on.</summary>
    public bool Replaced;
    /// <summary>Its end was a step.</summary>
    public bool Finished;
    public int ProcessId { get; } = transaction.Connection is NpgsqlConnection { State: ConnectionState.Open } connection ? connection.ProcessID : 0;

    public bool Ended
    {
        get
        {
            if (Replaced) return true;
            try { return transaction.Connection is null; }
            catch (ObjectDisposedException) { return true; }
        }
    }

    /// <summary>
    /// What the end of the transaction changes. Reads count too: they can hold locks, as a foreign key check does,
    /// and serialization failures depend on them.
    /// </summary>
    public Footprint Release() => Touched.Exclusive();
}
