using System.Linq.Expressions;

namespace Wallaby.Providers;

/// <summary>
/// A dependency a mapping declared on another table: changes there re-emit the mapped (primary) entity.
/// The storage provider resolves each declaration against its model when it builds the capture plan.
/// </summary>
public abstract record DependencyDeclaration;

/// <summary>A one-hop navigation on the primary entity (<c>DependsOn(e => e.Navigation)</c>).</summary>
/// <param name="Navigation">An <c>Expression&lt;Func&lt;TEntity, TNav&gt;&gt;</c> naming the navigation.</param>
public sealed record NavigationDependency(LambdaExpression Navigation) : DependencyDeclaration;

/// <summary>
/// A dependent table holding the primary entity's key, declared by property rather than by navigation
/// (a link or child table).
/// </summary>
/// <param name="DependentType">The entity type whose changes trigger the fan-out.</param>
/// <param name="DependentProperties">
/// Its properties holding the primary entity's key, in primary-key order.
/// </param>
public sealed record KeyColumnDependency(Type DependentType, IReadOnlyList<string> DependentProperties)
    : DependencyDeclaration;

/// <summary>
/// A referenced table whose key the primary entity holds, declared by property rather than by navigation.
/// </summary>
/// <param name="DependentType">The referenced entity type whose changes trigger the fan-out.</param>
/// <param name="PrimaryProperties">
/// The primary entity's properties holding the referenced key, in the referenced primary-key order.
/// </param>
public sealed record ReferenceDependency(Type DependentType, IReadOnlyList<string> PrimaryProperties)
    : DependencyDeclaration;

/// <summary>
/// A dependency reached through one or more intermediate tables: a change to a <paramref name="StartType"/>
/// row is followed hop by hop until it yields primary-entity keys.
/// </summary>
/// <param name="StartType">The entity type whose changes trigger the fan-out.</param>
/// <param name="StartProperties">
/// The start row's properties matched against the first hop; empty means its primary key.
/// </param>
/// <param name="Hops">The intermediate tables, in order. The last hop yields the primary entity's key.</param>
public sealed record PathDependency(
    Type StartType, IReadOnlyList<string> StartProperties, IReadOnlyList<DependencyPathHop> Hops)
    : DependencyDeclaration;

/// <summary>One intermediate table of a <see cref="PathDependency"/>.</summary>
/// <param name="ThroughType">The intermediate entity type.</param>
/// <param name="MatchProperties">Its properties matched against the previous step's values.</param>
/// <param name="NextProperties">Its properties carried to the next step.</param>
public sealed record DependencyPathHop(
    Type ThroughType, IReadOnlyList<string> MatchProperties, IReadOnlyList<string> NextProperties);
