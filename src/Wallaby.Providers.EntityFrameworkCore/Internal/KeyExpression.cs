using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore;

namespace Wallaby.Providers.EntityFrameworkCore.Internal;

/// <summary>
/// Reads the EF property names a key-selecting lambda names: a property (<c>e => e.OrderId</c>), a
/// shadow property (<c>e => EF.Property&lt;int&gt;(e, "OrderId")</c>), or several of either in an
/// anonymous type (<c>e => new { e.A, e.B }</c>) for a composite key.
/// </summary>
internal static class KeyExpression
{
    public static string[] PropertyNames(LambdaExpression expression, string method)
    {
        var body = Unconvert(expression.Body);
        if (body is NewExpression { Arguments.Count: > 0 } composite)
        {
            return [.. composite.Arguments.Select(argument => Single(argument, expression, method))];
        }
        return [Single(body, expression, method)];
    }

    private static string Single(Expression expression, LambdaExpression source, string method)
        => Unconvert(expression) switch
        {
            MemberExpression { Expression: ParameterExpression } member => member.Member.Name,
            MethodCallExpression
            {
                Method: { Name: nameof(EF.Property), DeclaringType: var declaring },
                Arguments: [ParameterExpression, ConstantExpression { Value: string name }],
            } when declaring == typeof(EF) => name,
            _ => throw new WallabyConfigurationException(
                $"{method}(...) must select key properties directly on the entity (e => e.OrderId, " +
                $"e => EF.Property<int>(e, \"OrderId\"), or e => new {{ e.A, e.B }}), got: {source.Body}."),
        };

    internal static Expression Unconvert(Expression expression)
    {
        while (expression is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } unary)
        {
            expression = unary.Operand;
        }
        return expression;
    }
}
