using Npgsql;

namespace Wallaby.Internal;

internal static class ReaderExtensions
{
    /// <summary>
    /// Read a column that may be NULL. For a value type, pass the nullable type (<c>long?</c>): with
    /// <c>long</c>, NULL reads as zero.
    /// </summary>
    internal static T? GetNullable<T>(this NpgsqlDataReader reader, string column)
    {
        var ordinal = reader.GetOrdinal(column);
        return reader.IsDBNull(ordinal) ? default : reader.GetFieldValue<T>(ordinal);
    }
}
