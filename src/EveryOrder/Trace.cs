using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace EveryOrder;

/// <summary>
/// Names a state by its causal history. Two orders with the same dependencies between steps bring the code and the
/// database to the same state, so it is enough to continue one of them.
/// </summary>
internal sealed class Trace(World world)
{
    private readonly Dictionary<string, UInt128> _lastOfActor = [];
    private readonly Dictionary<string, UInt128> _lastWrite = [];
    private readonly Dictionary<string, UInt128> _reads = [];
    private readonly Dictionary<Actor, Footprint> _blocked = [];

    public UInt128 State { get; private set; }

    public void Add(Actor actor, Decision decision, string step, Footprint footprint, IReadOnlyList<(Actor Actor, Footprint Footprint)> resumed)
    {
        if (actor.Parent is { } parent) _lastOfActor.TryAdd(actor.Name, _lastOfActor.GetValueOrDefault(parent.Name));
        var hash = Event($"{decision.Key}|{step}", actor.Name, footprint, 0);
        if (actor.Attempt?.Running is not null) _blocked[actor] = footprint;
        // This step freed a lock, so the steps that waited for it take effect now.
        foreach (var (waiter, now) in resumed.OrderBy(r => r.Actor.Name, StringComparer.Ordinal))
        {
            if (waiter == actor || !_blocked.Remove(waiter, out var held)) continue;
            held.Add(now);
            Event("resumed", waiter.Name, held, hash);
        }
    }

    private UInt128 Event(string what, string actor, Footprint footprint, UInt128 cause)
    {
        var text = new StringBuilder(what).Append('|').Append(cause).Append('|').Append(_lastOfActor.GetValueOrDefault(actor));
        var writes = footprint.Writes.ToHashSet();
        var reads = footprint.Reads.ToHashSet();
        reads.Add(Catalog.Everything);
        if (world.ClockMoves) reads.Add("clock"); // Code between steps can look at the clock.
        reads.ExceptWith(writes);
        foreach (var resource in writes.Union(reads).Order(StringComparer.Ordinal))
        {
            text.Append('|').Append(resource.Length).Append(':').Append(resource).Append('=').Append(_lastWrite.GetValueOrDefault(resource));
            if (writes.Contains(resource)) text.Append('+').Append(_reads.GetValueOrDefault(resource));
        }
        var hash = Hash(text.ToString());
        foreach (var resource in writes) { _lastWrite[resource] = hash; _reads.Remove(resource); }
        foreach (var resource in reads) _reads[resource] = _reads.GetValueOrDefault(resource) + hash;
        _lastOfActor[actor] = hash;
        State += hash;
        return hash;
    }

    public static UInt128 Hash(string text) =>
        BinaryPrimitives.ReadUInt128LittleEndian(SHA256.HashData(Encoding.UTF8.GetBytes(text)));
}
