using Wallaby.Providers;

namespace Wallaby.Internal.SelfConfig;

/// <summary>A table the publication should contain. <see cref="Columns"/> == null publishes the whole table.</summary>
internal sealed record PublicationTableSpec(
    QualifiedTable Table,
    IReadOnlyList<string>? Columns);
