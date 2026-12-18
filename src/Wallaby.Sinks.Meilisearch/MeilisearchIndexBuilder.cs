using Meilisearch;

namespace Wallaby.Sinks.Meilisearch;

/// <summary>
/// Per-index options for an index declared with <see cref="MeilisearchSinkOptions.ConfigureIndex"/>.
/// </summary>
public sealed class MeilisearchIndexBuilder
{
    private readonly MeilisearchSinkOptions _options;
    private readonly MeilisearchIndexConfig _config;

    internal MeilisearchIndexBuilder(MeilisearchSinkOptions options, MeilisearchIndexConfig config)
    {
        _options = options;
        _config = config;
    }

    /// <summary>
    /// Name configured attributes a document may leave out (see
    /// <see cref="MeilisearchIndexConfig.OptionalAttributes"/>). Every other configured attribute stays
    /// required by <see cref="MeilisearchSinkOptions.ValidateConfiguredAttributes"/>.
    /// </summary>
    public MeilisearchIndexBuilder OptionalAttributes(params IEnumerable<string> attributes)
    {
        ArgumentNullException.ThrowIfNull(attributes);
        _config.OptionalAttributes.UnionWith(attributes);
        return this;
    }

    /// <summary>Declare another index (see <see cref="MeilisearchSinkOptions.ConfigureIndex"/>).</summary>
    public MeilisearchIndexBuilder ConfigureIndex(string name, Action<Settings>? configure = null)
        => _options.ConfigureIndex(name, configure);
}
