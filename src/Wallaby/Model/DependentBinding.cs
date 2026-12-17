namespace Wallaby.Model;

/// <summary>
/// One lookup column in a <see cref="DependentBinding"/>: read <see cref="DependentColumn"/> from the
/// changed row in the dependent table, then match it against <see cref="PrimaryColumn"/> when re-reading
/// the primary table to find the affected primary keys.
/// </summary>
public sealed record DependentLookupColumn(string DependentColumn, string PrimaryColumn);

/// <summary>
/// A rule that fans a change in one table (the <see cref="DependentTable"/>) out to one or more
/// synthetic update events for a different mapped entity (the <see cref="PrimaryTable"/>).
/// </summary>
/// <remarks>
/// Two shapes are supported:
/// <list type="bullet">
///   <item><b>Reference navigation</b> (e.g. <c>Product.Category</c>): the dependent table is the
///   principal (<c>categories</c>); the lookup matches <c>categories.id</c> against the dependent-side
///   FK column on the primary (<c>products.category_id</c>).</item>
///   <item><b>Skip-navigation</b> (e.g. <c>Product.Tags</c>): the dependent table is the join
///   (<c>product_tags</c>); the lookup matches the join's FK column directly against the primary PK
///   (<c>product_tags.product_id</c> → <c>products.id</c>).</item>
/// </list>
/// Owned-entity side tables follow the same shape as the join-table case.
/// </remarks>
public sealed class DependentBinding
{
    /// <summary>The mapped (primary) table whose rows are re-emitted as synthetic updates.</summary>
    public required CapturedTable PrimaryTable { get; init; }

    /// <summary>The table whose changes trigger the fan-out (a navigation principal or a join/owned table).</summary>
    public required CapturedTable DependentTable { get; init; }

    /// <summary>How to map the changed dependent row back to the affected primary rows.</summary>
    public required IReadOnlyList<DependentLookupColumn> Lookup { get; init; }
}

/// <summary>
/// One intermediate table of a <see cref="DependentPathBinding"/>: rows whose
/// <see cref="MatchColumns"/> equal the previous step's values carry <see cref="NextColumns"/> on to the
/// next step.
/// </summary>
/// <param name="Table">The intermediate table; <see cref="NextColumns"/> are among its captured columns.</param>
/// <param name="MatchColumns">Columns matched against the previous step's values.</param>
/// <param name="NextColumns">Columns read from the matching rows.</param>
public sealed record DependentPathHop(
    CapturedTable Table, IReadOnlyList<string> MatchColumns, IReadOnlyList<string> NextColumns);

/// <summary>
/// A rule that fans a change in <see cref="StartTable"/> out to <see cref="PrimaryTable"/> rows reached
/// through intermediate tables: <see cref="StartColumns"/> are read from the changed row and followed
/// through each of the <see cref="Hops"/>; the last hop's values are primary keys of
/// <see cref="PrimaryTable"/>.
/// </summary>
/// <remarks>
/// The hops read current table state, so a path alone misses intermediate rows that are gone by the time
/// it runs. A provider that emits a path therefore also emits a binding for each intermediate table (a
/// shorter path, or a <see cref="DependentBinding"/> for the last hop), so removing an intermediate row
/// re-emits the primary rows it led to.
/// </remarks>
public sealed class DependentPathBinding
{
    /// <summary>The mapped (primary) table whose rows are re-emitted as synthetic updates.</summary>
    public required CapturedTable PrimaryTable { get; init; }

    /// <summary>The table whose changes trigger the fan-out.</summary>
    public required CapturedTable StartTable { get; init; }

    /// <summary>The columns read from the changed <see cref="StartTable"/> row.</summary>
    public required IReadOnlyList<string> StartColumns { get; init; }

    /// <summary>The intermediate tables, in order; at least one.</summary>
    public required IReadOnlyList<DependentPathHop> Hops { get; init; }
}
