using System.Text.Json;
using System.Text.Json.Serialization;

namespace Wallaby.Internal.Backfill;

/// <summary>
/// The backfill version of a table, from the versions declared by every mapping on it. Backfill state is
/// stored per table, so any single mapping's <c>WithBackfillVersion</c> bump re-backfills the table. The
/// snapshot flows through the router, so every sink mapped to the table receives it again (idempotent
/// upserts make that convergent over-delivery).
/// </summary>
internal static class BackfillVersioning
{
    /// <summary>
    /// Distinct declared versions sorted ordinally and '+'-joined; null when no mapping declares one. A
    /// readable summary: it stays the same when a mapping moves to a version another one already has, so
    /// changes are detected by <see cref="ByTarget"/>.
    /// </summary>
    public static string? Compose(IEnumerable<string> versions)
        => Join(versions.Distinct(StringComparer.Ordinal));

    private static string? Join(IEnumerable<string> versions)
    {
        var ordered = versions.Order(StringComparer.Ordinal).ToList();
        return ordered.Count == 0 ? null : string.Join('+', ordered);
    }

    /// <summary>
    /// The declared version (null for none) of each destination, by <see cref="SinkPurgeTarget.Key"/>. Mappings
    /// sharing a destination contribute one version each, duplicates included.
    /// </summary>
    public static IReadOnlyDictionary<string, string?> ByTarget(
        IEnumerable<(SinkPurgeTarget Target, string? Version)> mappings)
        => mappings
            .GroupBy(m => m.Target.Key, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => Join(g.Select(m => m.Version).OfType<string>()), StringComparer.Ordinal);

    public static string Serialize(IReadOnlyDictionary<string, string?> versions)
        => JsonSerializer.Serialize(versions, BackfillVersioningJsonContext.Default.IReadOnlyDictionaryStringString);

    public static IReadOnlyDictionary<string, string?>? Deserialize(string json)
        => JsonSerializer.Deserialize(json, BackfillVersioningJsonContext.Default.IReadOnlyDictionaryStringString);
}

[JsonSerializable(typeof(IReadOnlyDictionary<string, string?>))]
internal sealed partial class BackfillVersioningJsonContext : JsonSerializerContext;
