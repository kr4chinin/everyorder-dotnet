using System.Text.RegularExpressions;
using Npgsql;

namespace EveryOrder;

/// <summary>
/// Tells from the SQL text which tables a query touches. It overestimates on purpose: an extra table only makes the
/// search longer, a missed one could hide an order. SQL it doesn't understand touches everything.
/// </summary>
internal sealed partial class Catalog
{
    public const string Everything = "*";
    private const string AdvisoryLocks = "advisory locks";

    private readonly List<(Regex Name, string Resource)> _relations = [];
    private readonly List<Regex> _opaqueNames = [];
    private readonly HashSet<string> _opaqueTables;
    private readonly ILookup<string, string> _sequences;
    private readonly ILookup<string, string> _parents;
    private readonly ILookup<string, string> _children;
    private readonly ILookup<string, string> _childrenOnUpdate;
    private readonly Dictionary<string, (HashSet<string> Reads, HashSet<string> Writes)> _cache = [];

    private Catalog(List<string[]> relations, List<string[]> opaqueNames, List<string[]> opaqueTables, List<string[]> keys, List<string[]> sequences)
    {
        foreach (var row in relations) _relations.Add((Name(row[1], row[0]), row[2]));
        foreach (var row in opaqueNames) _opaqueNames.Add(Name(row[0]));
        _opaqueTables = opaqueTables.Select(row => row[0]).ToHashSet();
        _sequences = sequences.ToLookup(s => s[0], s => s[1]);
        _parents = keys.ToLookup(k => k[0], k => k[1]);
        _children = keys.ToLookup(k => k[1], k => k[0]);
        _childrenOnUpdate = keys.Where(k => k[2] is not ("a" or "r")).ToLookup(k => k[1], k => k[0]);
    }

    private static Regex Name(string name, string? schema = null)
    {
        name = name.Replace("\"", "\"\"");
        var prefix = schema is null ? "" : $@"(?:""?{Regex.Escape(schema)}""?\.)?";
        var start = schema is null ? @"(?<!\w)" : @"(?<![\w.""])";
        return new Regex($@"{start}{prefix}""?{Regex.Escape(name)}""?(?!\w)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    }

    public static async Task<Catalog> LoadAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct).ConfigureAwait(false);

        async Task<List<string[]>> Rows(string sql)
        {
            var rows = new List<string[]>();
            await using var command = new NpgsqlCommand(sql, connection);
            await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                rows.Add(Enumerable.Range(0, reader.FieldCount).Select(reader.GetString).ToArray());
            return rows;
        }

        const string user = "n.nspname <> 'information_schema' AND n.nspname NOT LIKE 'pg\\_%'";
        // A partition counts as its topmost table.
        const string root = """
            (SELECT rn.nspname || '.' || r.relname FROM pg_class r JOIN pg_namespace rn ON rn.oid = r.relnamespace
             WHERE r.oid = COALESCE(pg_partition_root(c.oid), c.oid))
            """;
        var relations = await Rows($"""
            SELECT n.nspname::text, c.relname::text, {root} FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p', 'S') AND {user}
            """).ConfigureAwait(false);
        // Views and functions can touch anything.
        var opaqueNames = await Rows($"""
            SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('v', 'm', 'f') AND {user}
            UNION SELECT p.proname::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE {user} AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
            """).ConfigureAwait(false);
        // So can triggers, rewrite rules, row security policies, old-style inheritance,
        // and defaults, constraints and indexes that call a function of the user or look a sequence up by its name.
        var opaqueTables = await Rows($"""
            SELECT {root} FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p') AND {user} AND (c.relrowsecurity OR c.relhasrules
                OR EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal)
                OR EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhparent
                           WHERE p.relkind = 'r' AND c.oid IN (i.inhrelid, i.inhparent))
                OR EXISTS (SELECT 1 FROM pg_attrdef a WHERE a.adrelid = c.oid
                           AND pg_get_expr(a.adbin, a.adrelid) ~* '\ylastval\(|\y(nextval|setval|currval)\((?!''[^'']*''::regclass)')
                OR EXISTS (SELECT 1 FROM pg_depend d JOIN pg_proc f ON d.refclassid = 'pg_proc'::regclass AND f.oid = d.refobjid
                           JOIN pg_namespace fn ON fn.oid = f.pronamespace
                           WHERE fn.nspname <> 'information_schema' AND fn.nspname NOT LIKE 'pg\_%' AND (
                                  d.classid = 'pg_attrdef'::regclass AND d.objid IN (SELECT oid FROM pg_attrdef WHERE adrelid = c.oid)
                               OR d.classid = 'pg_constraint'::regclass AND d.objid IN (SELECT oid FROM pg_constraint WHERE conrelid = c.oid)
                               OR d.classid = 'pg_class'::regclass AND d.objid IN (SELECT indexrelid FROM pg_index WHERE indrelid = c.oid))))
            """).ConfigureAwait(false);
        var keys = await Rows($"""
            SELECT {root}, (SELECT pn.nspname || '.' || p.relname FROM pg_class p JOIN pg_namespace pn ON pn.oid = p.relnamespace
                            WHERE p.oid = COALESCE(pg_partition_root(k.confrelid), k.confrelid)), k.confupdtype::text
            FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid WHERE k.contype = 'f'
            """).ConfigureAwait(false);
        // Two tables can take their ids from one sequence.
        var sequences = await Rows($"""
            SELECT {root}, sn.nspname || '.' || s.relname FROM pg_attrdef a JOIN pg_class c ON c.oid = a.adrelid
            JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = a.oid AND d.refclassid = 'pg_class'::regclass
            JOIN pg_class s ON s.oid = d.refobjid AND s.relkind = 'S' JOIN pg_namespace sn ON sn.oid = s.relnamespace
            UNION SELECT {root}, sn.nspname || '.' || s.relname FROM pg_depend d JOIN pg_class c ON c.oid = d.refobjid
            JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S' JOIN pg_namespace sn ON sn.oid = s.relnamespace
            WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('i', 'a')
            """).ConfigureAwait(false);
        return new Catalog(relations, opaqueNames, opaqueTables, keys, sequences);
    }

    /// <summary>These locks belong to the session, so the end of a transaction doesn't free them.</summary>
    public static bool TakesSessionLock(string sql) => SessionLock().IsMatch(sql);

    /// <summary>SET, LOCK and the like leave the snapshot to the next query.</summary>
    public static bool TakesSnapshot(string sql) => Snapshot().IsMatch(sql);

    public Footprint Touches(string sql)
    {
        (HashSet<string> Reads, HashSet<string> Writes) known;
        lock (_cache) if (!_cache.TryGetValue(sql, out known)) _cache[sql] = known = Analyze(sql);
        var footprint = new Footprint();
        footprint.Reads.UnionWith(known.Reads);
        footprint.Writes.UnionWith(known.Writes);
        return footprint;
    }

    private (HashSet<string>, HashSet<string>) Analyze(string sql)
    {
        HashSet<string> reads = [], writes = [];
        var advisory = sql.Contains("advisory", StringComparison.OrdinalIgnoreCase);
        if (advisory) writes.Add(AdvisoryLocks);

        var relations = _relations.Where(r => r.Name.IsMatch(sql)).Select(r => r.Resource).ToHashSet();
        if (relations.Count == 0 && !advisory || Dynamic().IsMatch(sql) || _opaqueNames.Any(o => o.IsMatch(sql))) writes.Add(Everything);

        if (Writing().IsMatch(sql))
        {
            writes.UnionWith(relations);
            if (Deleting().IsMatch(sql)) Cascade(_children);
            else Cascade(_childrenOnUpdate);
            foreach (var table in writes.ToArray())
            {
                reads.UnionWith(_parents[table]); // A foreign key reads and locks the parent.
                writes.UnionWith(_sequences[table]);
            }
        }
        else reads.UnionWith(relations);

        if (reads.Union(writes).Any(_opaqueTables.Contains)) writes.Add(Everything);
        return (reads, writes);

        void Cascade(ILookup<string, string> children)
        {
            var queue = new Queue<string>(relations);
            while (queue.TryDequeue(out var relation))
                foreach (var child in children[relation]) if (writes.Add(child)) queue.Enqueue(child);
        }
    }

    [GeneratedRegex(@"\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|SHARE|LOCK|CREATE|ALTER|DROP|CALL|DO|COPY|REFRESH)\b|\b(nextval|setval)\s*\(", RegexOptions.IgnoreCase)]
    private static partial Regex Writing();

    // The name of the object is in a parameter or an expression, or the SQL itself is.
    [GeneratedRegex(@"\b(nextval|setval|currval)\s*\((?!\s*'[^']*'\s*(::\s*regclass\s*)?[,)])|\b(lastval|to_regclass|query_to_xml|dblink\w*|lo_\w+)\s*\(|\b(EXECUTE|DO\s+(LANGUAGE|\$|'))", RegexOptions.IgnoreCase)]
    private static partial Regex Dynamic();

    [GeneratedRegex(@"^(\s|--[^\n]*(\n|$)|/\*.*?\*/|\()*(SELECT|INSERT|UPDATE|DELETE|MERGE|WITH|VALUES|TABLE)\b", RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex Snapshot();

    [GeneratedRegex(@"\bpg_(try_)?advisory_lock", RegexOptions.IgnoreCase)]
    private static partial Regex SessionLock();

    [GeneratedRegex(@"\b(DELETE|TRUNCATE|MERGE|DROP)\b", RegexOptions.IgnoreCase)]
    private static partial Regex Deleting();
}
