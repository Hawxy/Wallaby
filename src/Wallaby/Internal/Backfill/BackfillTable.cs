using Wallaby.Model;

namespace Wallaby.Internal.Backfill;

/// <summary>
/// One (sink, destination) pair a table's mappings deliver to, as a purge target. A scoped mapping's
/// destinations are computed per record and cannot be enumerated, so it is marked and skipped with a
/// warning instead of purged.
/// </summary>
internal sealed record SinkPurgeTarget(string SinkName, string? Destination, bool Scoped)
{
    /// <summary>
    /// The target's identity as persisted in backfill state. Both names are escaped, so neither a
    /// <c>/</c> in one nor a destination named like the scoped marker can make two targets share a key.
    /// </summary>
    public string Key
    {
        get
        {
            var sink = Uri.EscapeDataString(SinkName);
            return Scoped ? $"{sink}/@scoped"
                : Destination is null ? sink
                : $"{sink}/{Uri.EscapeDataString(Destination)}";
        }
    }
}

/// <summary>What one mapping contributes to the backfill of its table.</summary>
internal sealed record BackfillMapping(SinkPurgeTarget Target, string? Version, bool PurgeOnVersionChange);

/// <summary>
/// A mapped table as the backfill scheduler sees it: the composite of its mappings' declared backfill
/// versions, whether any mapping opted into purging on a version change, and the purge targets its
/// mappings deliver to.
/// </summary>
internal sealed record BackfillTable(
    CapturedTable Table,
    string? TransformVersion,
    bool PurgeOnVersionChange,
    IReadOnlyList<SinkPurgeTarget> PurgeTargets)
{
    /// <summary>The distinct keys of <see cref="PurgeTargets"/>.</summary>
    public IReadOnlyList<string> TargetKeys { get; } = [.. PurgeTargets.Select(t => t.Key).Distinct(StringComparer.Ordinal)];

    /// <summary>The declared version of each target; null compares <see cref="TransformVersion"/> instead.</summary>
    public IReadOnlyDictionary<string, string?>? TargetVersions { get; init; }

    /// <summary>Combine every mapping on <paramref name="table"/>; mappings sharing a target purge it once.</summary>
    public static BackfillTable FromMappings(CapturedTable table, IReadOnlyList<BackfillMapping> mappings)
        => new(
            table,
            TransformVersion: BackfillVersioning.Compose(mappings.Select(m => m.Version)),
            PurgeOnVersionChange: mappings.Any(m => m.PurgeOnVersionChange),
            PurgeTargets: [.. mappings.Select(m => m.Target).Distinct()])
        {
            TargetVersions = BackfillVersioning.ByTarget(mappings),
        };
}
