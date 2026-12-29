using System.Globalization;
using System.Text;

namespace EveryOrder;

/// <summary>How far to search.</summary>
public sealed record SearchOptions
{
    /// <summary>How many times a process can crash during one run.</summary>
    public int Crashes { get; init; }

    /// <summary>How many external calls can fail, lose their answer or land late during one run.</summary>
    public int Faults { get; init; }

    /// <summary>False if a call that returned an error never takes effect later.</summary>
    public bool LateCalls { get; init; } = true;

    public int MaxRuns { get; init; } = 200_000;
    public TimeSpan MaxTime { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>How long participants can go without reaching a step before the search gives up.</summary>
    public TimeSpan StepTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Experimental. Skips orders that differ only by swapping steps that share no tables. Much faster, but it relies on
    /// working out from the SQL text what a query touches, so a mistake there can hide an order.
    /// </summary>
    public bool Reduce { get; init; }
}

/// <summary>An order that breaks the rule.</summary>
/// <param name="Rule">What the rule said.</param>
/// <param name="Path">The decisions that lead there.</param>
/// <param name="Steps">The same decisions with their SQL or call.</param>
/// <param name="Outcome">What each participant returned.</param>
/// <param name="Reproduced">How many replays of the same steps broke the rule again. The message can differ.</param>
/// <param name="Replays">How many replays there was time for, at most three.</param>
public sealed record Break(string Rule, IReadOnlyList<Decision> Path, IReadOnlyList<string> Steps, string Outcome, int Reproduced, int Replays);

/// <summary>The result of a search.</summary>
public sealed record Report
{
    /// <summary>The order that breaks the rule, or null.</summary>
    public Break? Break { get; init; }

    /// <summary>True only if every order within the limits was tried and none broke the rule.</summary>
    public bool Holds { get; init; }

    /// <summary>Participants that never took a step. Their code is not checked: most likely their DbContext is set up without <c>UseEveryOrder</c>.</summary>
    public IReadOnlyList<string> WithoutSteps { get; init; } = [];

    /// <summary>Whether the search skipped orders it took for equivalent, see <see cref="SearchOptions.Reduce"/>.</summary>
    public bool Reduced { get; init; }

    public int Runs { get; init; }
    /// <summary>Runs that reached the end. The others stopped at a state that had already been seen.</summary>
    public int FullRuns { get; init; }
    public int States { get; init; }
    public int CrashRuns { get; init; }
    public int FaultRuns { get; init; }
    /// <summary>Runs where the code did not repeat its earlier steps. If there are any, the search is not complete.</summary>
    public int Diverged { get; init; }
    /// <summary>Broken runs that never broke again. If there are any, the search is not complete.</summary>
    public int Flaky { get; init; }
    /// <summary>How many runs ended with each set of results.</summary>
    public IReadOnlyDictionary<string, int> Outcomes { get; init; } = new Dictionary<string, int>();
    public TimeSpan Elapsed { get; init; }

    /// <summary>Throws unless every order was tried and the rule held.</summary>
    /// <param name="allowUnfinished">Accept a search that ran out of time without finding a broken order.</param>
    public void EnsureHolds(bool allowUnfinished = false)
    {
        if (Break is not null || WithoutSteps.Count > 0 || !Holds && !allowUnfinished) throw new OrderException(this);
    }

    public override string ToString()
    {
        var text = new StringBuilder();
        text.Append(Break is not null ? $"BROKEN: {Break.Rule} ({(Break.Replays == 0 ? "no time left to replay it" : $"again in {Break.Reproduced} of {Break.Replays} replays")})"
            : WithoutSteps.Count > 0 ? $"NOT CHECKED: no steps from {string.Join(", ", WithoutSteps)}. Is the DbContext set up with UseEveryOrder?"
            : Holds ? "HOLDS: every order was tried" + (Reduced ? " or skipped as equivalent" : "")
            : "NOT FOUND: not every order was tried");
        text.Append(CultureInfo.InvariantCulture, $"\nruns={Runs} full={FullRuns} states={States} crash-runs={CrashRuns} fault-runs={FaultRuns} diverged={Diverged} flaky={Flaky} time={Elapsed.TotalSeconds:F1}s");
        foreach (var outcome in Outcomes.OrderByDescending(o => o.Value)) text.Append($"\n  {outcome.Value} x {outcome.Key}");
        if (Break is null) return text.ToString();
        for (var i = 0; i < Break.Steps.Count; i++) text.Append($"\n{i + 1,3}. {Break.Steps[i]}");
        return text.Append("\nresult: " + Break.Outcome).ToString();
    }
}

/// <summary>Thrown by <see cref="Report.EnsureHolds"/>. The message is the whole report.</summary>
public sealed class OrderException(Report report) : Exception(report.ToString())
{
    public Report Report => report;
}
