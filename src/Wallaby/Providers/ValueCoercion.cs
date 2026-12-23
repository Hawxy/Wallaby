using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;
using Npgsql.NameTranslation;
using NpgsqlTypes;

namespace Wallaby.Providers;

/// <summary>
/// Coerces a raw value produced by the pgoutput decoder into a target CLR type, handling common
/// mismatches (enums, Guids, date/times, numerics). Storage providers layer their own conversion
/// machinery (e.g. EF Core value converters) on top of this.
/// </summary>
public static class ValueCoercion
{
    // Per-enum case-insensitive label map: one lookup per row instead of Enum.Parse's probes.
    private static readonly ConcurrentDictionary<Type, Dictionary<string, object>> EnumByLabel = new();

    /// <summary>Coerce <paramref name="rawValue"/> to <paramref name="targetType"/> (nullable-aware; null/DBNull → null).</summary>
    public static object? ToClr(object? rawValue, Type targetType)
    {
        if (rawValue is null || rawValue is DBNull)
        {
            return null;
        }

        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;

        if (target.IsInstanceOfType(rawValue))
        {
            return rawValue;
        }

        if (target.IsEnum)
        {
            if (rawValue is string enumText)
            {
                var map = EnumByLabel.GetOrAdd(target, BuildEnumMap);
                if (map.TryGetValue(enumText, out var cached))
                {
                    return cached;
                }
                return Enum.Parse(target, enumText, ignoreCase: true);
            }
            return Enum.ToObject(target, rawValue);
        }

        if (target == typeof(Guid))
        {
            return rawValue switch
            {
                string guidText => Guid.Parse(guidText),
                byte[] guidBytes => new Guid(guidBytes),
                _ => rawValue,
            };
        }

        if (target == typeof(DateTimeOffset))
        {
            return rawValue switch
            {
                DateTime dateTime => dateTime.Kind == DateTimeKind.Unspecified
                    ? new DateTimeOffset(DateTime.SpecifyKind(dateTime, DateTimeKind.Utc))
                    : new DateTimeOffset(dateTime),
                DateOnly dateOnly => new DateTimeOffset(dateOnly.ToDateTime(TimeOnly.MinValue), TimeSpan.Zero),
                string text => DateTimeOffset.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal),
                _ => rawValue,
            };
        }

        if (target == typeof(DateTime))
        {
            return rawValue switch
            {
                DateTimeOffset dateTimeOffset => dateTimeOffset.UtcDateTime,
                DateOnly dateOnly => dateOnly.ToDateTime(TimeOnly.MinValue),
                string text => DateTime.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal),
                _ => rawValue,
            };
        }

        // Npgsql decodes date as DateOnly, time as TimeOnly, and interval as TimeSpan; none of these
        // are IConvertible, so mismatched CLR properties need explicit bridges.
        if (target == typeof(DateOnly))
        {
            return rawValue switch
            {
                DateTime dateTime => DateOnly.FromDateTime(dateTime),
                string text => DateOnly.Parse(text, CultureInfo.InvariantCulture),
                _ => rawValue,
            };
        }

        if (target == typeof(TimeOnly))
        {
            return rawValue switch
            {
                TimeSpan timeSpan => TimeOnly.FromTimeSpan(timeSpan),
                DateTime dateTime => TimeOnly.FromDateTime(dateTime),
                string text => TimeOnly.Parse(text, CultureInfo.InvariantCulture),
                _ => rawValue,
            };
        }

        if (target == typeof(TimeSpan))
        {
            return rawValue switch
            {
                TimeOnly timeOnly => timeOnly.ToTimeSpan(),
                string text => TimeSpan.Parse(text, CultureInfo.InvariantCulture),
                _ => rawValue,
            };
        }

        // Keyset cursors persist bytea values as base64 strings.
        if (target == typeof(byte[]))
        {
            return rawValue switch
            {
                string base64 => Convert.FromBase64String(base64),
                _ => rawValue,
            };
        }

        // Under PerInstance array nullability a value-type array decodes as T[] when no element is
        // NULL, so a Nullable<T>[] target may receive a T[] value; widen it per element.
        if (target.IsArray && rawValue is Array && WidenArray(rawValue, target) is { } widened)
        {
            return widened;
        }

        if (rawValue is IConvertible)
        {
            return Convert.ChangeType(rawValue, target, CultureInfo.InvariantCulture);
        }

        return rawValue;
    }

    // Explicit per-type arms (not Array.CreateInstance) so the widening stays NativeAOT-compatible.
    private static object? WidenArray(object raw, Type target) => raw switch
    {
        bool[] a when target == typeof(bool?[]) => Widen(a),
        short[] a when target == typeof(short?[]) => Widen(a),
        int[] a when target == typeof(int?[]) => Widen(a),
        long[] a when target == typeof(long?[]) => Widen(a),
        uint[] a when target == typeof(uint?[]) => Widen(a),
        decimal[] a when target == typeof(decimal?[]) => Widen(a),
        double[] a when target == typeof(double?[]) => Widen(a),
        float[] a when target == typeof(float?[]) => Widen(a),
        Guid[] a when target == typeof(Guid?[]) => Widen(a),
        DateTime[] a when target == typeof(DateTime?[]) => Widen(a),
        DateTimeOffset[] a when target == typeof(DateTimeOffset?[]) => Widen(a),
        DateOnly[] a when target == typeof(DateOnly?[]) => Widen(a),
        TimeOnly[] a when target == typeof(TimeOnly?[]) => Widen(a),
        TimeSpan[] a when target == typeof(TimeSpan?[]) => Widen(a),
        _ => null,
    };

    private static T?[] Widen<T>(T[] source) where T : struct
    {
        var result = new T?[source.Length];
        for (var i = 0; i < source.Length; i++)
        {
            result[i] = source[i];
        }
        return result;
    }

    // A text value may be the member name (enums stored as strings) or a Postgres enum label, which Npgsql
    // derives from [PgName] or the snake_case member name. Member names win over labels that collide.
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "The fields of a preserved enum type are preserved with it; a missing field only skips its [PgName].")]
    private static Dictionary<string, object> BuildEnumMap(Type enumType)
    {
        // Case-insensitive lookup so we match Enum.Parse(ignoreCase: true) semantics.
        var map = new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase);
        foreach (var name in Enum.GetNames(enumType))
        {
            map[name] = Enum.Parse(enumType, name);
        }
        foreach (var name in Enum.GetNames(enumType))
        {
            if (enumType.GetField(name)?.GetCustomAttribute<PgNameAttribute>()?.PgName is { } label)
            {
                map.TryAdd(label, map[name]);
            }
        }
        foreach (var name in Enum.GetNames(enumType))
        {
            map.TryAdd(NpgsqlSnakeCaseNameTranslator.ConvertToSnakeCase(name, CultureInfo.InvariantCulture), map[name]);
        }
        return map;
    }
}
