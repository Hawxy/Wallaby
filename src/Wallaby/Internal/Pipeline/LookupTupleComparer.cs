namespace Wallaby.Internal.Pipeline;

/// <summary>Structural equality over lookup tuples, so deduping a tuple allocates nothing.</summary>
internal sealed class LookupTupleComparer : IEqualityComparer<object?[]>
{
    public static readonly LookupTupleComparer Instance = new();

    public bool Equals(object?[]? x, object?[]? y)
    {
        if (ReferenceEquals(x, y))
        {
            return true;
        }
        if (x is null || y is null || x.Length != y.Length)
        {
            return false;
        }
        for (var i = 0; i < x.Length; i++)
        {
            if (!object.Equals(x[i], y[i]))
            {
                return false;
            }
        }
        return true;
    }

    public int GetHashCode(object?[] values)
    {
        var hash = new HashCode();
        for (var i = 0; i < values.Length; i++)
        {
            hash.Add(values[i]);
        }
        return hash.ToHashCode();
    }
}
