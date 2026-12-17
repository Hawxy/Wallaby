using System.Linq.Expressions;
using Wallaby.Providers.EntityFrameworkCore.Internal;

namespace Wallaby.Providers.EntityFrameworkCore;

/// <summary>
/// Describes how a change to a <typeparamref name="TStart"/> row reaches the mapped entity through
/// intermediate tables, for <c>DependsOnPath(...)</c>. Key selectors name a property
/// (<c>l => l.OrderId</c>), a shadow property (<c>l => EF.Property&lt;int&gt;(l, "OrderId")</c>), or several
/// in an anonymous type for a composite key.
/// </summary>
/// <typeparam name="TStart">The entity type whose changes trigger the fan-out.</typeparam>
public sealed class DependencyPathBuilder<TStart>
    where TStart : class
{
    private readonly List<DependencyPathHop> _hops = [];
    private string[] _startProperties = [];

    internal DependencyPathBuilder()
    {
    }

    /// <summary>
    /// The <typeparamref name="TStart"/> properties matched against the first hop. Defaults to its
    /// primary key; name others when the first hop is reached through a foreign key the start row holds.
    /// </summary>
    public DependencyPathBuilder<TStart> From(Expression<Func<TStart, object?>> key)
    {
        ArgumentNullException.ThrowIfNull(key);
        _startProperties = KeyExpression.PropertyNames(key, nameof(From));
        return this;
    }

    /// <summary><see cref="From(Expression{Func{TStart, object}})"/> by EF model property name.</summary>
    public DependencyPathBuilder<TStart> From(params string[] propertyNames)
    {
        ArgumentNullException.ThrowIfNull(propertyNames);
        _startProperties = propertyNames;
        return this;
    }

    /// <summary>
    /// Follow the path through <typeparamref name="TLink"/>: rows whose <paramref name="match"/> equals
    /// the previous step's values carry <paramref name="next"/> on to the next step. The last hop's
    /// <paramref name="next"/> must be the mapped entity's primary key.
    /// </summary>
    public DependencyPathBuilder<TStart> Through<TLink>(
        Expression<Func<TLink, object?>> match, Expression<Func<TLink, object?>> next)
        where TLink : class
    {
        ArgumentNullException.ThrowIfNull(match);
        ArgumentNullException.ThrowIfNull(next);
        _hops.Add(new DependencyPathHop(
            typeof(TLink),
            KeyExpression.PropertyNames(match, nameof(Through)),
            KeyExpression.PropertyNames(next, nameof(Through))));
        return this;
    }

    /// <summary>
    /// <see cref="Through{TLink}(Expression{Func{TLink, object}}, Expression{Func{TLink, object}})"/> by
    /// EF model property name, for single-column keys.
    /// </summary>
    public DependencyPathBuilder<TStart> Through<TLink>(string matchProperty, string nextProperty)
        where TLink : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(matchProperty);
        ArgumentException.ThrowIfNullOrWhiteSpace(nextProperty);
        _hops.Add(new DependencyPathHop(typeof(TLink), [matchProperty], [nextProperty]));
        return this;
    }

    internal PathDependency Build() => new(typeof(TStart), _startProperties, [.. _hops]);
}
