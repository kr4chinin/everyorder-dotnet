using System.Diagnostics;
using Npgsql;

namespace EveryOrder;

/// <summary>The search. Orders with fewer switches, crashes and faults go first, so the first broken one is short.</summary>
public static class Explorer
{
    private const int Attempts = 5;
    private const int Replays = 3;
    private static readonly TimeSpan DeadlockGap = TimeSpan.FromMilliseconds(25);

    /// <summary>Runs the scenario again and again, each time in a new order, until the rule breaks or no orders are left.</summary>
    /// <param name="connectionString">A test database with its schema in place.</param>
    /// <param name="options">The limits of the search.</param>
    /// <param name="scenario">Called at the start of each run. It must create fresh data each time.</param>
    public static async Task<Report> SearchAsync(string connectionString, SearchOptions options, Scenario scenario)
    {
        var clock = Stopwatch.StartNew();
        // Outside the pool, or the search could take the connection that a participant needs.
        await using var probe = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await probe.OpenAsync();
        var seen = new HashSet<(UInt128, Decision)>();
        var states = new HashSet<UInt128>();
        var frontier = new PriorityQueue<Node, (int Cost, int Order)>();
        var outcomes = new Dictionary<string, int>();
        var silent = new Dictionary<string, bool>();
        int runs = 0, full = 0, diverged = 0, crashRuns = 0, faultRuns = 0, flaky = 0, order = 0;
        frontier.Enqueue(new Node([], []), (0, order++));

        Report Done(bool complete, Break? found)
        {
            var withoutSteps = silent.Where(s => s.Value).Select(s => s.Key).Order(StringComparer.Ordinal).ToArray();
            return new Report
            {
                Break = found, Holds = complete && diverged == 0 && flaky == 0 && withoutSteps.Length == 0, WithoutSteps = withoutSteps, Reduced = options.Reduce,
                Runs = runs, FullRuns = full, States = states.Count, CrashRuns = crashRuns, FaultRuns = faultRuns,
                Diverged = diverged, Flaky = flaky, Outcomes = outcomes, Elapsed = clock.Elapsed,
            };
        }

        var deadline = new Deadline(clock, options.MaxTime);
        while (frontier.TryDequeue(out var node, out _))
        {
            if (runs >= options.MaxRuns || deadline.Passed) return Done(false, null);
            runs++;
            var search = new Search(seen, states, (next, cost) => frontier.Enqueue(next, (cost, order++)));
            var run = await RepeatableAsync(() => RunAsync(node, options, scenario, probe, search, deadline));
            if (run.TimedOut) return Done(false, null);
            if (run.Diverged) { diverged++; continue; }
            foreach (var (name, noSteps) in run.Silent) silent[name] = noSteps && silent.GetValueOrDefault(name, true);
            if (run.Path.Any(d => d.Move == Move.Crash)) crashRuns++;
            if (run.Path.Any(d => d.Move is Move.Fail or Move.Lost or Move.Late)) faultRuns++;
            if (run.Cut) continue;
            full++;
            outcomes[run.Outcome] = outcomes.GetValueOrDefault(run.Outcome) + 1;
            if (run.Broken is null) continue;

            int again = 0, replays = 0;
            while (replays < Replays && !deadline.Passed)
            {
                var repeat = await RepeatableAsync(() => RunAsync(new Node(run.Path, run.Menus), options, scenario, probe, null, deadline));
                if (repeat.TimedOut || deadline.Passed) break;
                replays++;
                if (repeat is { Diverged: false, Broken: not null }) again++;
            }
            if (again == 0 && replays > 0) { flaky++; continue; }
            return Done(false, new Break(run.Broken, run.Path, run.Steps, run.Outcome, again, replays));
        }
        return Done(true, null);
    }

    private sealed record Node(IReadOnlyList<Decision> Path, IReadOnlyList<UInt128> Menus);

    private sealed record Deadline(Stopwatch Clock, TimeSpan Limit)
    {
        public bool Passed => Clock.Elapsed > Limit;
        public TimeSpan Left => Passed ? TimeSpan.Zero : Limit - Clock.Elapsed;

        /// <summary>False if the time ran out first.</summary>
        public async Task<bool> WaitAsync(Task task)
        {
            while (!task.IsCompleted && !Passed)
                await Task.WhenAny(task, Task.Delay(TimeSpan.FromMilliseconds(Math.Clamp((Limit - Clock.Elapsed).TotalMilliseconds, 1, 60_000))));
            return !Passed;
        }

        /// <summary>Lets the code of the user notice that the time is up. False if it did not finish in time.</summary>
        public async Task<bool> WaitAsync(Task task, World world)
        {
            if (await WaitAsync(task)) return true;
            await world.GiveUpAsync();
            await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(1)));
            return false;
        }
    }
    private sealed record Run(IReadOnlyList<Decision> Path, IReadOnlyList<UInt128> Menus, IReadOnlyList<string> Steps, string Outcome,
        string? Broken, bool Cut, bool Diverged, bool TimedOut, IReadOnlyList<(string Name, bool NoSteps)> Silent);

    /// <summary>What the runs of a search share. A replay of a found order has none.</summary>
    private sealed record Search(HashSet<(UInt128, Decision)> Seen, HashSet<UInt128> States, Action<Node, int> Branch);

    /// <summary>Postgres can pick another deadlock victim from time to time, so an order gets a few chances to repeat itself.</summary>
    private static async Task<Run> RepeatableAsync(Func<Task<Run>> run)
    {
        var result = await run();
        for (var i = 1; i < Attempts && result.Diverged; i++) result = await run();
        return result;
    }

    private static async Task<Run> RunAsync(Node node, SearchOptions options, Scenario scenario, NpgsqlConnection probe, Search? search, Deadline deadline)
    {
        var world = new World(deadline.Left);
        var setup = Task.Run(() => scenario(world));
        if (!await deadline.WaitAsync(setup, world)) return new Run([], [], [], "", null, false, false, true, []);
        var rule = await setup;
        var trace = new Trace(world);
        List<Decision> path = [];
        List<UInt128> menus = [];
        List<string> steps = [];
        bool cut = false, diverged = false, timedOut = false;
        var working = new HashSet<string>();
        world.Start();
        try
        {
            await SettleAsync(world, probe, options, deadline);
            while (true)
            {
                if (deadline.Passed) { timedOut = true; break; }
                var ready = world.Actors.Where(a => a is { Finished: false, Attempt.Waiting: not null }).ToArray();
                if (ready.Length == 0)
                {
                    diverged = path.Count < node.Path.Count; // The code finished earlier than it did before.
                    break;
                }
                var moves = Moves(ready, path, options);
                var menu = Menu(ready, moves); // Another step that has appeared or gone would mean other orders, even if this one goes on as before.
                Decision choice;
                if (path.Count < node.Path.Count)
                {
                    choice = node.Path[path.Count];
                    if (!moves.Contains(choice) || menu != node.Menus[path.Count]) { diverged = true; break; }
                }
                else if (search is null) { diverged = true; break; } // The code did more than it did before.
                else
                {
                    var state = options.Reduce ? trace.State : Exact(path);
                    search.States.Add(state);
                    var fresh = moves.Where(m => search.Seen.Add((state, m))).ToArray();
                    if (fresh.Length == 0) { cut = true; break; }
                    choice = fresh[0];
                    foreach (var other in fresh.Skip(1))
                    {
                        var next = new Node([.. path, other], [.. menus, menu]);
                        search.Branch(next, Cost(next.Path));
                    }
                }

                var actor = world.Actors.Single(a => a.Name == choice.Actor);
                var step = actor.Attempt!.Waiting!;
                path.Add(choice);
                menus.Add(menu);
                if (!step.Automatic) working.Add(actor.Name);
                var blockedBefore = world.Actors.Where(a => a.Attempt?.Running is not null).Select(a => (Actor: a, Attempt: a.Attempt!, Step: a.Attempt!.Running!)).ToArray();
                var attempt = actor.Attempt;
                var open = attempt.Transactions.ToArray();
                if (choice.Move == Move.Crash)
                {
                    if (!await actor.Attempt.AbandonAsync(step, probe)) { diverged = true; break; }
                }
                else
                {
                    if (open.Length > 0 && step.IsQuery) await KeepVictimAsync(blockedBefore.Select(b => b.Step));
                    actor.Attempt.Release(choice.Move);
                }
                await SettleAsync(world, probe, options, deadline);

                var resumed = blockedBefore.Where(b => b.Attempt.Running != b.Step).ToArray();
                var aborted = await AbortedAsync(probe, resumed.Select(r => r.Attempt).Append(attempt));
                var footprint = choice.Move == Move.Crash ? attempt.Touched.Exclusive() : Freed(attempt, aborted);
                if (choice.Move != Move.Crash) footprint.Add(step.Footprint);
                var blocked = actor.Attempt?.Running == step;
                trace.Add(actor, choice, step.Identity, footprint, resumed.Select(r => (r.Actor, Freed(r.Attempt, aborted))).ToArray());
                steps.Add($"{choice}: {Short(step.Label)}{(blocked ? "  [waits for a lock]" : "")}");
            }

            if (world.Fatal is { } fatal) throw new EngineException(fatal.Message + "\n" + string.Join('\n', steps), fatal);
            if (world.Actors.FirstOrDefault(a => a.EngineError is not null) is { } faulty)
                throw new EngineException($"{faulty.Name}: {faulty.EngineError!.Message}\n" + string.Join('\n', steps), faulty.EngineError);
            var silent = world.Actors.Where(a => a.Finished).Select(a => (a.Name, !working.Contains(a.Name))).ToArray();
            if (cut || diverged || timedOut) return new Run(path, menus, steps, "", null, cut, diverged, timedOut, silent);
            var outcome = string.Join(" | ", world.Results.Select(r => $"{r.Key}={r.Value}"));
            var check = Task.Run(() => rule());
            if (!await deadline.WaitAsync(check, world) && (!check.IsCompletedSuccessfully || check.Result is null))
                return new Run(path, menus, steps, "", null, false, false, true, silent);
            return new Run(path, menus, steps, outcome, await check, false, false, false, silent);
        }
        finally
        {
            if (timedOut) await world.GiveUpAsync();
            await StopAsync(world, probe);
            world.ForgetTime();
        }

    }

    /// <summary>Everything that could be decided here: who can go on, with which step, and what can happen to it.</summary>
    private static UInt128 Menu(Actor[] ready, Decision[] moves) => Trace.Hash(
        string.Concat(ready.OrderBy(a => a.Name, StringComparer.Ordinal).Select(a => $"{a.Name.Length}:{a.Name}{a.Attempt!.Waiting!.Identity.Length}:{a.Attempt.Waiting.Identity}"))
        + "|" + string.Join(';', moves.Select(m => m.Key).Order(StringComparer.Ordinal)));

    /// <summary>
    /// In a deadlock Postgres gives up on the one whose timer fires first, normally the one that waited first.
    /// With too little time between the two waits the victim is random, and the order can't be repeated.
    /// </summary>
    private static async Task KeepVictimAsync(IEnumerable<PendingStep> waiting)
    {
        foreach (var step in waiting)
            if (DeadlockGap - Stopwatch.GetElapsedTime(step.Started) is { Ticks: > 0 } left) await Task.Delay(left);
    }

    /// <summary>What an attempt has just freed besides its step: by a dispose without commit, or by an error that aborted its transaction.</summary>
    private static Footprint Freed(Attempt attempt, HashSet<int> aborted)
    {
        var footprint = new Footprint();
        foreach (var transaction in attempt.Transactions.ToArray())
        {
            if (transaction.Ended)
            {
                attempt.Transactions.Remove(transaction);
                if (!transaction.Finished)
                    throw attempt.Actor.World.Stop(new EngineException($"{attempt.Actor.Name}: a transaction ended without a step, so other participants had no chance to go before it. "
                        + "Set the context up with UseEveryOrder, and wrap the commit, rollback or dispose of your own transaction in World.SqlAsync."));
            }
            else if (!aborted.Contains(transaction.ProcessId)) continue;
            footprint.Add(transaction.Release());
        }
        return footprint;
    }

    /// <summary>After an error Postgres frees the locks at once, long before the code calls rollback.</summary>
    private static async Task<HashSet<int>> AbortedAsync(NpgsqlConnection probe, IEnumerable<Attempt> attempts)
    {
        var processes = attempts.Where(a => !a.Abandoned).SelectMany(a => a.Transactions.ToArray()).Where(t => !t.Ended && t.ProcessId > 0).Select(t => t.ProcessId).ToArray();
        var aborted = new HashSet<int>();
        if (processes.Length == 0) return aborted;
        await using var command = new NpgsqlCommand("SELECT pid FROM pg_stat_activity WHERE pid = ANY($1) AND state = 'idle in transaction (aborted)'", probe) { Parameters = { new() { Value = processes } } };
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync()) aborted.Add(reader.GetInt32(0));
        return aborted;
    }

    private static Decision[] Moves(Actor[] ready, List<Decision> path, SearchOptions options)
    {
        var last = path.Count == 0 ? null : path[^1].Actor;
        var ordered = ready.OrderBy(a => a.Name == last ? 0 : 1).ToArray(); // First keep going with the same participant.
        var moves = ordered.Select(a => new Decision(a.Name, Move.Run)).ToList();
        if (path.Count(d => d.Move is Move.Fail or Move.Lost or Move.Late) < options.Faults)
            foreach (var actor in ordered.Where(a => a.Attempt!.Waiting!.CanFail))
            {
                moves.Add(new(actor.Name, Move.Fail));
                moves.Add(new(actor.Name, Move.Lost));
                if (options.LateCalls) moves.Add(new(actor.Name, Move.Late));
            }
        if (path.Count(d => d.Move == Move.Crash) < options.Crashes)
            moves.AddRange(ordered.Where(a => a.CanCrash && a.Attempt!.Steps > 0).Select(a => new Decision(a.Name, Move.Crash)));
        return moves.ToArray();
    }

    private static int Cost(IReadOnlyList<Decision> path)
    {
        var cost = path.Count(d => d.Move != Move.Run);
        for (var i = 1; i < path.Count; i++) if (path[i].Actor != path[i - 1].Actor) cost++;
        return cost;
    }

    private static UInt128 Exact(List<Decision> path) => Trace.Hash(string.Concat(path.Select(d => d.Key + ";")));

    private static string Short(string sql)
    {
        var line = string.Join(' ', sql.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
        return line.Length > 150 ? line[..150] + " ..." : line;
    }

    /// <summary>Waits until each participant reaches a step, finishes or gets stuck on someone else's lock.</summary>
    private static async Task SettleAsync(World world, NpgsqlConnection probe, SearchOptions options, Deadline deadline)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            var changed = world.Changed;
            var actors = world.Actors;
            var active = actors.Where(a => !a.Finished && a.Attempt?.Waiting is null).ToArray();
            if (active.Length == 0) return;
            // SQL that bypasses EF Core is not a step, but it can wait for a lock too. It uses the connection of the last step.
            var pids = active.Select(a => a.Attempt?.Running?.ProcessId
                ?? (a.Attempt is { LastProcessId: > 0 } at ? at.LastProcessId : (int?)null)).ToArray();
            if (pids.All(p => p is not null) && !changed.IsCompleted)
            {
                await Task.WhenAny(changed, Task.Delay(1));
                if (!changed.IsCompleted && await AllBlockedAsync(probe, pids.Select(p => p!.Value).ToArray())
                    && !changed.IsCompleted && actors.Any(a => !a.Finished && a.Attempt?.Waiting is not null)) return;
            }
            if (world.Fatal is not null || deadline.Passed) return;
            if (clock.Elapsed > options.StepTimeout)
                throw world.Stop(new EngineException($"No step for {options.StepTimeout.TotalSeconds:F0}s: " + string.Join(", ", active.Select(a => $"{a.Name} [{Short(a.Attempt?.Running?.Label ?? "code between steps")}]"))));
            await Task.WhenAny(changed, Task.Delay(20));
        }
    }

    /// <summary>True if all of them wait for locks and there is no deadlock. Postgres breaks a deadlock itself, so that one is worth waiting for.</summary>
    private static async Task<bool> AllBlockedAsync(NpgsqlConnection probe, int[] processes)
    {
        var blockers = new Dictionary<int, int[]>();
        await using (var command = new NpgsqlCommand("SELECT pid, pg_blocking_pids(pid) FROM unnest($1) AS pid", probe) { Parameters = { new() { Value = processes } } })
        await using (var reader = await command.ExecuteReaderAsync())
            while (await reader.ReadAsync()) blockers[reader.GetInt32(0)] = reader.GetFieldValue<int[]>(1);
        if (blockers.Values.Any(b => b.Length == 0)) return false;
        bool Cycles(int start, int at, HashSet<int> visited) => blockers.TryGetValue(at, out var next)
            && next.Any(n => n == start || visited.Add(n) && Cycles(start, n, visited));
        return !processes.Any(p => Cycles(p, p, []));
    }

    /// <summary>Ends an unfinished run: frees its locks and returns its connections to the pool.</summary>
    private static async Task StopAsync(World world, NpgsqlConnection probe)
    {
        world.Stopping = true;
        for (var clock = Stopwatch.StartNew(); clock.Elapsed < TimeSpan.FromSeconds(10);)
        {
            var left = world.Actors.Where(a => !a.Finished).ToArray();
            if (left.Length == 0) return;
            foreach (var attempt in left.Select(a => a.Attempt).OfType<Attempt>())
            {
                if (attempt.Running is null && attempt.Waiting is { } step) await attempt.AbandonAsync(step, probe);
            }
            if (clock.Elapsed > TimeSpan.FromSeconds(1))
                foreach (var attempt in left.Select(a => a.Attempt).OfType<Attempt>()) await attempt.TerminateAsync(probe);
            await Task.WhenAny(world.Changed, Task.Delay(5));
        }
        if (world.Fatal is null) throw new EngineException("Some participants did not stop after the run: "
            + string.Join(", ", world.Actors.Where(a => !a.Finished).Select(a => a.Name)));
    }
}
