namespace Wallaby.Model;

/// <summary>
/// The set of tables selected for capture, derived from the storage provider's model. Built once at
/// startup and used for self-configuration, decoding, and materialization. Includes both the directly
/// mapped (primary) tables and any tables captured only to drive dependent fan-out.
/// </summary>
public sealed class WallabyModel
{
    private readonly Dictionary<(string Schema, string Table), CapturedTable> _byQualifiedName;
    private readonly Dictionary<Type, CapturedTable> _byClrType;
    private readonly Dictionary<(string Schema, string Table), List<DependentBinding>> _bindingsByDependentTable;
    private readonly Dictionary<(string Schema, string Table), List<DependentPathBinding>> _pathsByStartTable;
    private readonly Dictionary<(string Schema, string Table), string[]> _nonKeyLookupColumns;

    /// <summary>Create a model with no dependent fan-out bindings.</summary>
    public WallabyModel(IReadOnlyList<CapturedTable> tables)
        : this(tables, Array.Empty<DependentBinding>())
    {
    }

    /// <summary>Create a model from captured tables and the dependent fan-out bindings between them.</summary>
    public WallabyModel(
        IReadOnlyList<CapturedTable> tables, IReadOnlyList<DependentBinding> dependentBindings,
        IReadOnlyList<string>? warnings = null, IReadOnlyList<DependentPathBinding>? dependentPaths = null)
    {
        Tables = tables ?? throw new ArgumentNullException(nameof(tables));
        DependentBindings = dependentBindings ?? throw new ArgumentNullException(nameof(dependentBindings));
        DependentPaths = dependentPaths ?? [];
        Warnings = warnings ?? [];

        _byQualifiedName = tables.ToDictionary(t => (t.Schema, t.TableName));
        // A CLR type may be shared across primary/dependent captures; the first (primary) capture wins.
        _byClrType = tables.GroupBy(t => t.EntityClrType).ToDictionary(g => g.Key, g => g.First());

        _bindingsByDependentTable = new Dictionary<(string, string), List<DependentBinding>>();
        foreach (var binding in dependentBindings)
        {
            var key = (binding.DependentTable.Schema, binding.DependentTable.TableName);
            if (!_bindingsByDependentTable.TryGetValue(key, out var list))
            {
                list = [];
                _bindingsByDependentTable[key] = list;
            }
            list.Add(binding);
        }

        _pathsByStartTable = new Dictionary<(string, string), List<DependentPathBinding>>();
        foreach (var path in DependentPaths)
        {
            var key = (path.StartTable.Schema, path.StartTable.TableName);
            if (!_pathsByStartTable.TryGetValue(key, out var list))
            {
                list = [];
                _pathsByStartTable[key] = list;
            }
            list.Add(path);
        }

        // Every column a fan-out reads from a changed row, per source table.
        var readColumns = dependentBindings
            .Select(b => (Table: b.DependentTable, Columns: b.Lookup.Select(l => l.DependentColumn)))
            .Concat(DependentPaths.Select(p => (Table: p.StartTable, Columns: p.StartColumns.AsEnumerable())));
        _nonKeyLookupColumns = new Dictionary<(string, string), string[]>();
        foreach (var group in readColumns.GroupBy(r => (r.Table.Schema, r.Table.TableName)))
        {
            var table = group.First().Table;
            var outsideKey = group
                .SelectMany(r => r.Columns)
                .Where(column => table.PrimaryKey.All(pk => pk.ColumnName != column))
                .Distinct(StringComparer.Ordinal)
                .ToArray();
            if (outsideKey.Length > 0)
            {
                _nonKeyLookupColumns[group.Key] = outsideKey;
            }
        }
    }

    /// <summary>All captured tables (primary mappings plus any tables captured only for fan-out).</summary>
    public IReadOnlyList<CapturedTable> Tables { get; }

    /// <summary>Rules that fan a dependent-table change out to synthetic primary-table updates.</summary>
    public IReadOnlyList<DependentBinding> DependentBindings { get; }

    /// <summary>Rules that fan a change out to primary rows reached through intermediate tables.</summary>
    public IReadOnlyList<DependentPathBinding> DependentPaths { get; }

    /// <summary>True when a change to some captured table fans out to another table's rows.</summary>
    public bool HasFanout => DependentBindings.Count > 0 || DependentPaths.Count > 0;

    /// <summary>
    /// Provider warnings about capture gaps in this model (e.g. an owned member whose data is not on the
    /// entity's rows and stays at its default when materialized). Logged once at host startup.
    /// </summary>
    public IReadOnlyList<string> Warnings { get; }

    /// <summary>Find a captured table by schema and name, or null if not captured.</summary>
    public CapturedTable? FindByRelation(string schema, string table)
        => _byQualifiedName.GetValueOrDefault((schema, table));

    /// <summary>Find a captured table by mapped entity type, or null if not captured.</summary>
    public CapturedTable? FindByClrType(Type entityClrType)
        => _byClrType.GetValueOrDefault(entityClrType);

    /// <summary>Bindings whose dependent table matches; empty when the table is not a fan-out source.</summary>
    public IReadOnlyList<DependentBinding> FindBindingsForDependent(string schema, string table)
        => _bindingsByDependentTable.TryGetValue((schema, table), out var list)
            ? list
            : Array.Empty<DependentBinding>();

    /// <summary>Path bindings that start at the table; empty when no path starts there.</summary>
    public IReadOnlyList<DependentPathBinding> FindPathsFromStart(string schema, string table)
        => _pathsByStartTable.TryGetValue((schema, table), out var list)
            ? list
            : Array.Empty<DependentPathBinding>();

    /// <summary>
    /// The columns a fan-out reads from this table that are outside its primary key. A delete, or an
    /// update that changes one, carries the old value only under <c>REPLICA IDENTITY FULL</c>; without it
    /// the rows that depended on the old value are not re-emitted. Empty when every lookup column is a
    /// key column, or the table is not a fan-out source.
    /// </summary>
    public IReadOnlyList<string> FindNonKeyLookupColumns(string schema, string table)
        => _nonKeyLookupColumns.TryGetValue((schema, table), out var columns)
            ? columns
            : Array.Empty<string>();
}
