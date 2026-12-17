using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Wallaby.Model;

namespace Wallaby.Providers.EntityFrameworkCore.Internal;

/// <summary>
/// Resolves a dependency declared via <c>DependsOn(...)</c> or one of its variants against the EF model.
/// A one-hop dependency becomes a <see cref="DependencyResolution"/>: the dependent
/// <see cref="IEntityType"/> whose table needs to be captured and the column lookup that turns its row
/// changes into primary-key parameters for fan-out. Three navigation shapes are supported (each reduces
/// to "find the FK and the row that holds it"): reference to a principal (e.g.
/// <c>Product.Category</c>), collection to a dependent (e.g. <c>Product.ProductLabels</c> or
/// <c>Category.Products</c>), and skip-navigation (e.g. <c>Product.Tags</c> backed by an implicit join
/// entity). A key or reference dependency names the same columns directly, with no navigation. A path
/// dependency becomes one <see cref="PathResolution"/> per table it passes through.
/// </summary>
internal static class DependencyAnalyzer
{
    public static ResolvedDependency Resolve(IEntityType primary, DependencyDeclaration declaration)
    {
        ArgumentNullException.ThrowIfNull(primary);
        ArgumentNullException.ThrowIfNull(declaration);

        return declaration switch
        {
            NavigationDependency navigation => new([Analyze(primary, navigation.Navigation)], []),
            KeyColumnDependency key => new([ResolveKey(primary, key)], []),
            ReferenceDependency reference => new([ResolveReferencedKey(primary, reference)], []),
            PathDependency path => ResolvePath(primary, path),
            _ => throw new WallabyConfigurationException(
                $"Dependency declaration '{declaration.GetType().Name}' on '{primary.ClrType.Name}' is not " +
                "supported by the EF Core provider."),
        };
    }

    private static DependencyResolution ResolveKey(IEntityType primary, KeyColumnDependency declaration)
    {
        var method = $"DependsOnKey<{primary.ClrType.Name}, {declaration.DependentType.Name}>(...)";
        var dependent = FindEntityType(primary, declaration.DependentType, method);
        var dependentCols = FindProperties(dependent, declaration.DependentProperties, method);
        var primaryCols = PrimaryKeyOf(primary, method);
        EnsureComparable(dependentCols, primaryCols, method, $"the primary key of '{primary.ClrType.Name}'");
        return BuildResolution(primary, dependent, dependentCols, primaryCols, method);
    }

    private static DependencyResolution ResolveReferencedKey(IEntityType primary, ReferenceDependency declaration)
    {
        var method = $"DependsOnReference<{primary.ClrType.Name}, {declaration.DependentType.Name}>(...)";
        var dependent = FindEntityType(primary, declaration.DependentType, method);
        var primaryCols = FindProperties(primary, declaration.PrimaryProperties, method);
        var dependentCols = PrimaryKeyOf(dependent, method);
        EnsureComparable(primaryCols, dependentCols, method, $"the primary key of '{dependent.ClrType.Name}'");
        return BuildResolution(primary, dependent, dependentCols, primaryCols, method);
    }

    // A path's hops read current state, so every table it passes through gets a binding of its own:
    // the start and each hop but the last begin a (shorter) path, and the last hop holds the primary
    // key directly. Removing an intermediate row then re-emits the primary rows it led to.
    private static ResolvedDependency ResolvePath(IEntityType primary, PathDependency declaration)
    {
        var method = $"DependsOnPath<{primary.ClrType.Name}, {declaration.StartType.Name}>(...)";
        if (declaration.Hops.Count == 0)
        {
            throw new WallabyConfigurationException(
                $"{method} declares no Through<TLink>(...) hop. Use DependsOnKey or DependsOnReference for " +
                "a table that holds, or is referenced by, the entity's key directly.");
        }

        var start = FindEntityType(primary, declaration.StartType, method);
        var startCols = declaration.StartProperties.Count == 0
            ? PrimaryKeyOf(start, method)
            : FindProperties(start, declaration.StartProperties, method);

        var hops = new List<(IEntityType EntityType, IReadOnlyList<IProperty> Match, IReadOnlyList<IProperty> Next)>();
        var previous = startCols;
        var previousName = $"the start key of '{start.ClrType.Name}'";
        foreach (var hop in declaration.Hops)
        {
            var through = FindEntityType(primary, hop.ThroughType, method);
            var match = FindProperties(through, hop.MatchProperties, method);
            var next = FindProperties(through, hop.NextProperties, method);
            EnsureComparable(match, previous, method, previousName);
            hops.Add((through, match, next));
            previous = next;
            previousName = $"the values carried from '{through.ClrType.Name}'";
        }

        var primaryKey = PrimaryKeyOf(primary, method);
        EnsureComparable(previous, primaryKey, method, $"the primary key of '{primary.ClrType.Name}'");

        var resolvedHops = hops
            .Select(h => new PathHopResolution(h.EntityType, ColumnNames(h.Match, h.EntityType), ColumnNames(h.Next, h.EntityType)))
            .ToList();
        var paths = new List<PathResolution> { new(start, ColumnNames(startCols, start), resolvedHops) };
        for (var i = 0; i < resolvedHops.Count - 1; i++)
        {
            paths.Add(new PathResolution(resolvedHops[i].EntityType, resolvedHops[i].NextColumns, [.. resolvedHops.Skip(i + 1)]));
        }

        var last = hops[^1];
        return new ResolvedDependency([BuildResolution(primary, last.EntityType, last.Next, primaryKey, method)], paths);
    }

    private static IEntityType FindEntityType(IEntityType primary, Type clrType, string method)
        => primary.Model.FindEntityType(clrType)
           ?? throw new WallabyConfigurationException(
               $"{method}: '{clrType.FullName}' is not part of the DbContext model.");

    private static IReadOnlyList<IProperty> FindProperties(
        IEntityType entityType, IReadOnlyList<string> names, string method)
    {
        if (names.Count == 0)
        {
            throw new WallabyConfigurationException($"{method} names no property of '{entityType.ClrType.Name}'.");
        }
        return [.. names.Select(name => entityType.FindProperty(name)
            ?? throw new WallabyConfigurationException(
                $"{method}: '{entityType.ClrType.Name}.{name}' is not a mapped scalar property."))];
    }

    private static IReadOnlyList<IProperty> PrimaryKeyOf(IEntityType entityType, string method)
        => entityType.FindPrimaryKey()?.Properties
           ?? throw new WallabyConfigurationException(
               $"{method}: '{entityType.ClrType.Name}' has no primary key.");

    // Lookup values are compared and bound as the columns' provider values, so both sides must agree on
    // that type (a value-converted key and a plain one holding the same store type do).
    private static void EnsureComparable(
        IReadOnlyList<IProperty> properties, IReadOnlyList<IProperty> target, string method, string targetName)
    {
        var names = string.Join(", ", properties.Select(p => $"{p.DeclaringType.ClrType.Name}.{p.Name}"));
        if (properties.Count != target.Count)
        {
            throw new WallabyConfigurationException(
                $"{method}: [{names}] has {properties.Count} column(s) but {targetName} has {target.Count}. " +
                "Name one property per key column, in key order.");
        }
        for (var i = 0; i < properties.Count; i++)
        {
            if (ProviderType(properties[i]) != ProviderType(target[i]))
            {
                throw new WallabyConfigurationException(
                    $"{method}: '{properties[i].DeclaringType.ClrType.Name}.{properties[i].Name}' " +
                    $"({ProviderType(properties[i]).Name}) cannot be matched against {targetName} " +
                    $"('{target[i].Name}' is {ProviderType(target[i]).Name}).");
            }
        }
    }

    private static Type ProviderType(IProperty property)
    {
        var type = property.FindTypeMapping()?.Converter?.ProviderClrType ?? property.ClrType;
        return Nullable.GetUnderlyingType(type) ?? type;
    }

    private static IReadOnlyList<string> ColumnNames(IReadOnlyList<IProperty> properties, IEntityType entityType)
        => [.. properties.Select(p => GetColumnName(p, entityType))];

    public static DependencyResolution Analyze(IEntityType primary, LambdaExpression navigation)
    {
        ArgumentNullException.ThrowIfNull(primary);
        ArgumentNullException.ThrowIfNull(navigation);

        var memberName = ExtractMemberName(navigation, primary.ClrType);

        if (primary.FindNavigation(memberName) is { } nav)
        {
            return ResolveReference(primary, nav);
        }

        if (primary.FindSkipNavigation(memberName) is { } skip)
        {
            return ResolveSkip(primary, skip);
        }

        throw new WallabyConfigurationException(
            $"'{primary.ClrType.FullName}.{memberName}' is not an EF Core navigation. " +
            $"DependsOn must point at a reference, collection, or skip-navigation property.");
    }

    /// <summary>The single member name the expression accesses, or null for unsupported shapes
    /// (which <see cref="Analyze"/> rejects with its own error).</summary>
    public static string? TryExtractMemberName(LambdaExpression expression)
    {
        var body = expression.Body;
        while (body is UnaryExpression unary
               && (unary.NodeType == ExpressionType.Convert || unary.NodeType == ExpressionType.ConvertChecked))
        {
            body = unary.Operand;
        }

        return body is MemberExpression member ? member.Member.Name : null;
    }

    private static string ExtractMemberName(LambdaExpression expression, Type primaryClrType)
        => TryExtractMemberName(expression)
           ?? throw new WallabyConfigurationException(
               $"DependsOn expression on '{primaryClrType.FullName}' must be a single navigation property access " +
               $"(e.g. p => p.Category), got: {expression}.");

    private static DependencyResolution ResolveReference(IEntityType primary, INavigation nav)
    {
        // The FK has two sides. Whichever side is NOT the primary mapping is the "dependent table" for
        // fan-out purposes: a row change there must re-read the primary.
        var fk = nav.ForeignKey;

        IEntityType dependentEntityType;          // its row changes trigger fan-out
        IReadOnlyList<IProperty> dependentCols;   // FK columns read from the changed row
        IReadOnlyList<IProperty> primaryCols;     // matching columns on the primary table

        if (nav.IsOnDependent)
        {
            // Primary holds the FK (e.g. Product.CategoryId) and the nav points at the principal
            // (Category). Fan-out triggers on Category row changes.
            dependentEntityType = fk.PrincipalEntityType;
            dependentCols = fk.PrincipalKey.Properties; // e.g. Category.Id
            primaryCols = fk.Properties;                // e.g. Product.CategoryId
        }
        else
        {
            // The nav points at the FK-bearing side (a collection on the principal, e.g.
            // Product.ProductLabels or Category.Products). Fan-out triggers on the dependent table.
            dependentEntityType = fk.DeclaringEntityType;
            dependentCols = fk.Properties;              // e.g. ProductLabel.ProductId
            primaryCols = fk.PrincipalKey.Properties;   // e.g. Product.Id
        }

        return BuildResolution(
            primary, dependentEntityType, dependentCols, primaryCols, $"'{primary.ClrType.Name}.{nav.Name}'");
    }

    private static DependencyResolution ResolveSkip(IEntityType primary, ISkipNavigation skip)
    {
        // skip.ForeignKey points from the implicit join entity at the declaring primary
        // (e.g. ProductLabels.ProductId → Product.Id). The join entity's table is the dependent.
        var fk = skip.ForeignKey;
        return BuildResolution(
            primary,
            dependentEntityType: skip.JoinEntityType,
            dependentCols: fk.Properties,
            primaryCols: fk.PrincipalKey.Properties,
            source: $"'{primary.ClrType.Name}.{skip.Name}'");
    }

    private static DependencyResolution BuildResolution(
        IEntityType primary,
        IEntityType dependentEntityType,
        IReadOnlyList<IProperty> dependentCols,
        IReadOnlyList<IProperty> primaryCols,
        string source)
    {
        if (dependentCols.Count != primaryCols.Count)
        {
            throw new WallabyConfigurationException(
                $"Foreign key for {source} has mismatched column counts; cannot fan out.");
        }

        var lookup = new List<DependentLookupColumn>(dependentCols.Count);
        for (var i = 0; i < dependentCols.Count; i++)
        {
            lookup.Add(new DependentLookupColumn(
                DependentColumn: GetColumnName(dependentCols[i], dependentEntityType),
                PrimaryColumn: GetColumnName(primaryCols[i], primary)));
        }

        return new DependencyResolution(dependentEntityType, lookup);
    }

    private static string GetColumnName(IProperty property, IEntityType entityType)
    {
        var storeObject = StoreObjectIdentifier.Table(entityType.GetTableName()!, entityType.GetSchema());
        return property.GetColumnName(storeObject)
               ?? throw new WallabyConfigurationException(
                   $"Property '{entityType.ClrType.Name}.{property.Name}' has no column on table " +
                   $"'{entityType.GetSchema()}.{entityType.GetTableName()}'.");
    }
}

internal sealed record DependencyResolution(IEntityType DependentEntityType, IReadOnlyList<DependentLookupColumn> Lookup);

/// <summary>A change to <see cref="StartEntityType"/> followed through <see cref="Hops"/> to primary keys.</summary>
internal sealed record PathResolution(
    IEntityType StartEntityType, IReadOnlyList<string> StartColumns, IReadOnlyList<PathHopResolution> Hops);

internal sealed record PathHopResolution(
    IEntityType EntityType, IReadOnlyList<string> MatchColumns, IReadOnlyList<string> NextColumns);

/// <summary>Everything one declaration resolves to: its one-hop lookups and its paths.</summary>
internal sealed record ResolvedDependency(
    IReadOnlyList<DependencyResolution> Bindings, IReadOnlyList<PathResolution> Paths);
