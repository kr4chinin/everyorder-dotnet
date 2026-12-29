using Npgsql;

namespace EveryOrder;

/// <summary>What happens at the step a participant is about to take.</summary>
public enum Move
{
    /// <summary>The step runs normally.</summary>
    Run,
    /// <summary>The process dies before the step. Its open transaction rolls back.</summary>
    Crash,
    /// <summary>The external call fails and has no effect.</summary>
    Fail,
    /// <summary>The external call takes effect, but its answer is lost.</summary>
    Lost,
    /// <summary>The caller sees an error, and the call takes effect some time later.</summary>
    Late,
}

/// <summary>One decision of the search: who takes the next step and what happens to it.</summary>
public readonly record struct Decision(string Actor, Move Move)
{
    /// <summary>Unlike <see cref="ToString"/>, never the same for two different decisions.</summary>
    internal string Key => $"{Actor.Length}:{Actor}:{(int)Move}";

    public override string ToString() => Move == Move.Run ? Actor : $"{Actor}!{Move.ToString().ToLowerInvariant()}";
}

/// <summary>Sets up fresh data and participants for one run and returns the rule to check after it.</summary>
public delegate Task<Rule> Scenario(World world);

/// <summary>Checks the final state. Returns null if it is fine, otherwise says what is wrong.</summary>
public delegate Task<string?> Rule();

/// <summary>One run: its participants, external calls and clock.</summary>
public sealed class World
{
    private readonly Lock _gate = new();
    private readonly List<Actor> _actors = [];
    private readonly SortedDictionary<string, string> _results = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _timeUp = new();
    private TaskCompletionSource _changed = NewSignal();
    private bool _started;

    internal volatile bool Stopping;
    internal volatile Exception? Fatal;
    internal bool ClockMoves { get; private set; }

    internal World(TimeSpan left) { if (left < TimeSpan.FromDays(24)) _timeUp.CancelAfter(left + TimeSpan.FromMilliseconds(50)); } // Never before the search itself knows.

    /// <summary>A <see cref="TimeProvider"/> that moves only when a <see cref="Time"/> participant takes a step.</summary>
    public ManualClock Clock { get; } = new(new DateTimeOffset(2030, 1, 1, 9, 0, 0, TimeSpan.Zero));

    /// <summary>Cancelled when the search runs out of time. Pass it to slow queries in the setup and the rule, so that they don't outlive the search.</summary>
    public CancellationToken TimeUp => _timeUp.Token;

    internal Task GiveUpAsync() => _timeUp.CancelAsync();
    internal void ForgetTime() { if (!_timeUp.IsCancellationRequested) _timeUp.CancelAfter(Timeout.InfiniteTimeSpan); }

    /// <summary>What each participant returned: its result, "crashed" or "threw ExceptionName". Read it in the rule.</summary>
    public IReadOnlyDictionary<string, string> Results => _results;

    internal IReadOnlyList<Actor> Actors { get { lock (_gate) return _actors.ToArray(); } }

    /// <summary>A plain request. If its process crashes, nobody retries it.</summary>
    public void Request(string name, Func<Task<string>> body) => Add(new Actor(this, name, async actor =>
    {
        try { return await actor.AttemptAsync(async () =>
            {
                await BeginningAsync().ConfigureAwait(false);
                return await body().ConfigureAwait(false);
            }).ConfigureAwait(false) ?? "crashed"; }
        catch (Exception e) when (e is not EngineException) { return "threw " + e.GetType().Name; }
    }));

    /// <summary>
    /// A message handler with at-least-once delivery. The message comes again if the handler throws or if its
    /// process crashes before the ack. <paramref name="body"/> gets the delivery number, starting from 1.
    /// </summary>
    /// <param name="name">The name shown in the trace.</param>
    /// <param name="body">The handler.</param>
    /// <param name="maxDeliveries">After this many exceptions the message goes to the dead letter queue. Crashes don't count.</param>
    public void Consumer(string name, Func<int, Task<string>> body, int maxDeliveries = 3) => Add(new Actor(this, name, async actor =>
    {
        var failures = 0;
        for (var delivery = 1; ; delivery++)
        {
            var number = delivery;
            try
            {
                var result = await actor.AttemptAsync(async () =>
                {
                    await BeginningAsync().ConfigureAwait(false);
                    var done = await body(number).ConfigureAwait(false);
                    await StepAsync("ack " + name, "queue:" + name, StepKind.Automatic).ConfigureAwait(false);
                    return done;
                }).ConfigureAwait(false);
                if (result is not null) return result;
            }
            catch (Exception e) when (e is not EngineException)
            {
                if (++failures >= maxDeliveries) return "dead-letter " + e.GetType().Name;
            }
        }
    }));

    // Without it the code before the first step would run at once, and always see the clock before any jump.
    private Task BeginningAsync() => ClockMoves ? StepAsync("start", "clock", StepKind.Automatic) : Task.CompletedTask;

    /// <summary>Lets time pass: each jump can happen between any two steps of the others.</summary>
    public void Time(string name, params TimeSpan[] jumps)
    {
        ClockMoves = true;
        Add(new Actor(this, name, async actor => await actor.AttemptAsync(async () =>
        {
            foreach (var jump in jumps)
            {
                await StepAsync($"time +{jump}", "clock").ConfigureAwait(false);
                Clock.Advance(jump);
            }
            return "passed";
        }).ConfigureAwait(false) ?? "stopped") { CanCrash = false });
    }

    /// <summary>An external call. With <see cref="SearchOptions.Faults"/> it can fail, lose its answer or land late.</summary>
    /// <param name="name">The name shown in the trace.</param>
    /// <param name="effect">What the other side does. Runs as one step.</param>
    /// <param name="touches">What the call changes. Calls that touch different things are treated as independent.</param>
    /// <param name="error">The error the caller sees. <see cref="TimeoutException"/> by default.</param>
    /// <param name="canFail">False if this call never fails in the scenario.</param>
    /// <param name="ct">Cancels the wait for the step.</param>
    public async Task<T> CallAsync<T>(string name, Func<Task<T>> effect, string touches = "external",
        Func<Exception>? error = null, bool canFail = true, CancellationToken ct = default)
    {
        if (Actor.Current is not { } attempt) return await effect().ConfigureAwait(false);
        Exception Error() => error?.Invoke() ?? new TimeoutException(name);

        var move = await attempt.BeginAsync(StepKind.Call, "call " + name, new Footprint { Writes = { touches } }, canFail, null, ct).ConfigureAwait(false);
        try
        {
            switch (move)
            {
                case Move.Fail:
                    throw Error();
                case Move.Late:
                    Add(new Actor(this, attempt.Actor.NextLateName(name), async late => await late.AttemptAsync(async () =>
                    {
                        await StepAsync("late " + name, touches).ConfigureAwait(false);
                        await effect().ConfigureAwait(false);
                        return "arrived";
                    }).ConfigureAwait(false) ?? "stopped") { CanCrash = false, Parent = attempt.Actor });
                    throw Error();
            }
        }
        finally { attempt.End(); }

        var result = await effect().ConfigureAwait(false);
        return move == Move.Lost ? throw Error() : result;
    }

    /// <summary>
    /// A point where another participant can go first. Put it before code that touches shared state the engine can't see,
    /// such as a cache or a static field. For SQL that bypasses EF Core use <see cref="SqlAsync{T}"/>.
    /// </summary>
    /// <param name="name">The name shown in the trace.</param>
    /// <param name="touches">What the code after this point changes.</param>
    public static Task StepAsync(string name, string touches) => StepAsync(name, touches, StepKind.Point);

    private static async Task StepAsync(string name, string touches, StepKind kind)
    {
        if (Actor.Current is not { } attempt) return;
        await attempt.BeginAsync(kind, name, new Footprint { Writes = { touches } }, false, null, default).ConfigureAwait(false);
        attempt.End();
    }

    /// <summary>
    /// A step for SQL that bypasses EF Core, such as Dapper or a raw <see cref="NpgsqlCommand"/>. Wrap each query, and the
    /// commit or rollback too if the transaction was not started by EF Core. The step can wait for a lock.
    /// </summary>
    /// <param name="connection">The open connection that <paramref name="run"/> uses. If other steps come before the first query, call <see cref="Track"/> right after opening it.</param>
    /// <param name="name">The name shown in the trace.</param>
    /// <param name="run">Runs the SQL.</param>
    public static async Task<T> SqlAsync<T>(NpgsqlConnection connection, string name, Func<Task<T>> run)
    {
        if (Actor.Current is not { } attempt) return await run().ConfigureAwait(false);
        var footprint = new Footprint { Writes = { Catalog.Everything } };
        attempt.HoldsSession = true; // It could be a lock of the session. The engine doesn't know.
        foreach (var transaction in attempt.Transactions.Where(t => !t.Ended && t.Transaction.Connection == connection)) transaction.Touched.Add(footprint);
        await attempt.BeginAsync(StepKind.Raw, name, footprint, false, connection, default).ConfigureAwait(false);
        try { return await run().ConfigureAwait(false); }
        finally
        {
            foreach (var transaction in attempt.Transactions.Where(t => t.Ended)) transaction.Finished = true;
            attempt.End();
        }
    }

    /// <summary>Tells the engine about a connection opened without EF Core, so that a crash closes it.</summary>
    public static void Track(NpgsqlConnection connection) => Actor.Current?.Own(connection);

    private void Add(Actor actor)
    {
        bool run;
        lock (_gate)
        {
            if (_actors.Any(a => a.Name == actor.Name)) throw new EngineException($"There is already a participant named '{actor.Name}'.");
            _actors.Add(actor);
            run = _started;
        }
        if (run) actor.Start();
        Signal();
    }

    internal void Start()
    {
        Actor[] all;
        lock (_gate) { _started = true; all = _actors.ToArray(); }
        foreach (var actor in all) actor.Start();
    }

    /// <summary>Remembers an engine error even if the code under test swallows it.</summary>
    internal Exception Stop(Exception error) { Fatal ??= error; Signal(); return error; }

    internal void Finished(Actor actor, string result)
    {
        lock (_gate) _results[actor.Name] = result;
        actor.Finished = true; // Only after the result is stored, or the rule could run without it.
        Signal();
    }

    internal void Signal()
    {
        TaskCompletionSource changed;
        lock (_gate) { changed = _changed; _changed = NewSignal(); }
        changed.TrySetResult();
    }

    internal Task Changed { get { lock (_gate) return _changed.Task; } }
    internal static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>The scenario or the engine is wrong, not the code under test.</summary>
public sealed class EngineException(string message, Exception? inner = null) : Exception(message, inner);
