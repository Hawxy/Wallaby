namespace Wallaby.Abstractions;

/// <summary>
/// A materialized change. The current row state is exposed
/// both as a typed entity (<see cref="Entity"/>) and as a property-name keyed bag
/// (<see cref="Record"/>); modified columns' previous values are in <see cref="Changes"/>.
/// </summary>
/// <param name="Action">The kind of change.</param>
/// <param name="Metadata">Source/commit provenance.</param>
/// <param name="Entity">
/// The current row materialized into its mapped CLR entity. Null for deletes when the
/// row no longer exists, or when materialization is not applicable.
/// </param>
/// <param name="Record">
/// Current column values keyed by property name; a flattened owned or complex member's properties
/// key by their dotted member path (e.g. <c>Address.Street</c>).
/// </param>
/// <param name="Changes">
/// Previous values of changed columns (keyed like <see cref="Record"/>) for updates/deletes,
/// subject to the table's <c>REPLICA IDENTITY</c>. Null for inserts and backfill reads.
/// </param>
/// <param name="PrimaryKey">The primary key values, in key ordinal order.</param>
public sealed record ChangeEvent(
    ChangeAction Action,
    ChangeMetadata Metadata,
    object? Entity,
    IReadOnlyDictionary<string, object?> Record,
    IReadOnlyDictionary<string, object?>? Changes,
    IReadOnlyList<object> PrimaryKey)
{
    /// <summary>The CLR type of the mapped entity for the source table.</summary>
    public Type EntityClrType { get; init; } = typeof(object);

    /// <summary>
    /// The primary key of this change as a <see cref="DocumentKey"/>.
    /// </summary>
    public DocumentKey Key => field ??= new DocumentKey(PrimaryKey);

    /// <summary>
    /// The row an update replaced, in the form of its delete, so routing can find the document it was
    /// delivered under. Null when the change carried no old row, or when the primary key changed (the old row
    /// is then an event of its own, see <see cref="IsReplacedRow"/>).
    /// </summary>
    internal Lazy<ChangeEvent?>? ReplacedRow { get; set; }

    /// <summary>True for the delete that stands for the old key of an update that changed the primary key.</summary>
    internal bool IsReplacedRow { get; init; }
}

/// <summary>
/// Strongly-typed view of a <see cref="ChangeEvent"/> for a known entity type, handed to
/// provider-typed transform implementations (e.g. <c>IWallabyEfTransform&lt;TEntity&gt;</c> from
/// Wallaby.Providers.EntityFrameworkCore).
/// </summary>
public sealed record ChangeEvent<TEntity>(
    ChangeAction Action,
    ChangeMetadata Metadata,
    TEntity? Entity,
    IReadOnlyDictionary<string, object?> Record,
    IReadOnlyDictionary<string, object?>? Changes,
    IReadOnlyList<object> PrimaryKey)
    where TEntity : class
{
    /// <summary>The CLR type of the mapped entity (<typeparamref name="TEntity"/>).</summary>
    public Type EntityClrType => typeof(TEntity);

    /// <summary>The primary key of this change as a <see cref="DocumentKey"/>.</summary>
    public DocumentKey Key
    {
        get => field ??= new DocumentKey(PrimaryKey);
        internal init;
    }

    /// <summary>The single-column primary key cast to <typeparamref name="TKey"/>.</summary>
    /// <exception cref="InvalidOperationException">The key is composite; use <see cref="PrimaryKey"/> or <see cref="Key"/>.</exception>
    public TKey GetPrimaryKey<TKey>()
    {
        if (PrimaryKey.Count != 1)
        {
            throw new InvalidOperationException(
                $"GetPrimaryKey<{typeof(TKey).Name}>() requires a single-column primary key, but " +
                $"'{Metadata.QualifiedTableName}' has {PrimaryKey.Count} key columns. Use PrimaryKey or Key instead.");
        }
        return (TKey)PrimaryKey[0];
    }
}
