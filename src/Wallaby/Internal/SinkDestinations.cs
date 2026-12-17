using Wallaby.Abstractions;
using Wallaby.DependencyInjection;

namespace Wallaby.Internal;

/// <summary>Destination identity: a mapping without a destination and one naming the sink's default are the same.</summary>
internal static class SinkDestinations
{
    /// <summary>The destination a mapping delivers to on <paramref name="sink"/>; null when neither names one.</summary>
    public static string? Resolve(ISink sink, string? destination)
        => destination ?? (sink as ISinkDefaultDestination)?.DefaultDestination;

    /// <summary>
    /// Several mappings of one entity on a sink must each deliver to a distinct destination, and none may
    /// compute its destination per row. <paramref name="defaultDestination"/> stands in for mappings that
    /// name no destination.
    /// </summary>
    public static void ValidateDistinct(SinkRegistration sink, string? defaultDestination)
    {
        foreach (var group in sink.Mappings.GroupBy(m => m.EntityClrType).Where(g => g.Count() > 1))
        {
            if (group.Any(m => m.DestinationSelector is not null))
            {
                throw new WallabyConfigurationException(
                    $"Sink '{sink.Name}' maps {group.Key.Name} more than once, and one mapping uses " +
                    "ScopedDestination(...). A scoped destination is only supported on an entity's single " +
                    "mapping for a sink.");
            }

            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var mapping in group)
            {
                var destination = mapping.Destination ?? defaultDestination;
                if (!seen.Add(destination ?? ""))
                {
                    throw new WallabyConfigurationException(
                        $"Sink '{sink.Name}' maps {group.Key.Name} more than once to " +
                        (destination is null ? "its default destination" : $"destination '{destination}'") +
                        ". Mappings of one entity on a sink need distinct destinations: set " +
                        "ToDestination(...) on each.");
                }
            }
        }
    }
}
