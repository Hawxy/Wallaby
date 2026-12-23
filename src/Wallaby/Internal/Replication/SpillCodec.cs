using System.Collections;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Net;
using System.Net.NetworkInformation;
using System.Text.Json;
using System.Text.Json.Serialization;
using NpgsqlTypes;
using Wallaby.Abstractions;
using Wallaby.Model;

namespace Wallaby.Internal.Replication;

/// <summary>
/// Serializes a <see cref="RawChange"/> to/from a self-describing UTF-8 JSON form for spilling a streamed (large)
/// transaction out of memory and reading it back at commit. Unlike <c>KeysetCodec</c> (which is told each
/// element's target type on the way out), this records a per-value type tag so the exact decoded CLR value is
/// reconstructed without the EF model; the downstream materializer then coerces it as for a live change.
/// The types the decoder produces, and arrays of them, are tagged explicitly; anything else falls back to
/// type-tagged reflection-based JSON, which is read back while spilling so that a type JSON cannot carry fails
/// loudly instead of being altered. The fallback is unavailable in trimmed/NativeAOT hosts, where such values
/// fail the spill with a descriptive error instead.
/// <para>
/// Shared by the built-in spill backends, which own their own framing (length-prefixed bytes on disk, a
/// <c>bytea</c> column in the database); both store the same canonical UTF-8 bytes.
/// </para>
/// </summary>
internal static partial class SpillCodec
{
    /// <summary>Serialize a change to its canonical UTF-8 JSON bytes.</summary>
    public static byte[] Encode(RawChange change) =>
        JsonSerializer.SerializeToUtf8Bytes(ToRow(change), SpillJsonContext.Default.SpillRow);

    /// <summary>Reconstruct a change from its canonical UTF-8 JSON bytes.</summary>
    public static RawChange Decode(ReadOnlySpan<byte> utf8) => FromRow(
        JsonSerializer.Deserialize(utf8, SpillJsonContext.Default.SpillRow)
            ?? throw new InvalidOperationException("Spilled change row was null."));

    private static SpillRow ToRow(RawChange change) => new(
        change.Schema,
        change.TableName,
        change.RelationId,
        (int)change.Action,
        Encode(change.NewValues),
        change.OldValues is null ? null : Encode(change.OldValues));

    private static RawChange FromRow(SpillRow row) => new()
    {
        RelationId = row.RelationId,
        Schema = row.Schema,
        TableName = row.Table,
        Action = (ChangeAction)row.Action,
        NewValues = Decode(row.New),
        OldValues = row.Old is null ? null : Decode(row.Old),
    };

    private static SpillColumn[] Encode(IReadOnlyList<RawColumn> columns)
    {
        var result = new SpillColumn[columns.Count];
        for (var i = 0; i < columns.Count; i++)
        {
            var c = columns[i];
            if (c.IsUnchangedToast)
            {
                result[i] = new SpillColumn(c.ColumnName, true, null, null, null);
            }
            else if (c.Value is Array array && FindElement(array, out var nullable) is { } element)
            {
                result[i] = new SpillColumn(
                    c.ColumnName, false, (nullable ? "an:" : "a:") + element.Tag, EncodeLengths(array),
                    EncodeArray(array));
            }
            else
            {
                var (tag, text) = EncodeValue(c.Value);
                result[i] = new SpillColumn(c.ColumnName, false, tag, text, null);
            }
        }
        return result;
    }

    private static RawColumn[] Decode(SpillColumn[] columns)
    {
        var result = new RawColumn[columns.Length];
        for (var i = 0; i < columns.Length; i++)
        {
            var c = columns[i];
            result[i] = c.Toast
                ? new RawColumn { ColumnName = c.Name, Value = null, IsUnchangedToast = true }
                : new RawColumn
                {
                    ColumnName = c.Name,
                    Value = c.Items is { } items ? DecodeArray(c.Tag!, c.Text, items) : DecodeValue(c.Tag!, c.Text),
                };
        }
        return result;
    }

    // Tag + invariant-culture text per scalar CLR type. "j:<assembly-qualified-name>" is the fallback for any
    // other type, carrying reflection-serialized JSON; it round-trips within the same process (the spill never
    // outlives one).
    private static (string Tag, string? Text) EncodeValue(object? value) => value switch
    {
        null => ("0", null),
        bool b => ("b", b ? "1" : "0"),
        byte u8 => ("u8", u8.ToString(CultureInfo.InvariantCulture)),
        short s => ("i16", s.ToString(CultureInfo.InvariantCulture)),
        int i => ("i32", i.ToString(CultureInfo.InvariantCulture)),
        long l => ("i64", l.ToString(CultureInfo.InvariantCulture)),
        uint u => ("u32", u.ToString(CultureInfo.InvariantCulture)),
        ulong ul => ("u64", ul.ToString(CultureInfo.InvariantCulture)),
        decimal m => ("dec", m.ToString(CultureInfo.InvariantCulture)),
        double d => ("f64", d.ToString("R", CultureInfo.InvariantCulture)),
        float f => ("f32", f.ToString("R", CultureInfo.InvariantCulture)),
        string str => ("s", str),
        char ch => ("c", ch.ToString()),
        Guid g => ("g", g.ToString("D")),
        DateTime dt => ("dt", dt.ToString("O", CultureInfo.InvariantCulture)),
        DateTimeOffset dto => ("dto", dto.ToString("O", CultureInfo.InvariantCulture)),
        DateOnly d => ("d", d.ToString("O", CultureInfo.InvariantCulture)),
        TimeOnly t => ("t", t.ToString("O", CultureInfo.InvariantCulture)),
        TimeSpan ts => ("ts", ts.ToString("c", CultureInfo.InvariantCulture)),
        IPAddress ip => ("ip", ip.ToString()),
        PhysicalAddress mac => ("mac", mac.ToString()),
        BitArray bits => ("bits", EncodeBits(bits)),
        IPNetwork network => ("net", network.ToString()),
        NpgsqlTsVector vector => ("tsv", vector.ToString()),
        NpgsqlTsQuery query => ("tsq", query.ToString()),
        NpgsqlLogSequenceNumber lsn => ("lsn", lsn.ToString()),
        NpgsqlTid tid => ("tid", string.Create(CultureInfo.InvariantCulture, $"{tid.BlockNumber},{tid.OffsetNumber}")),
        NpgsqlPath path => ("path", EncodePath(path)),
        NpgsqlRange<int> range => ("r:i32", EncodeRange(range)),
        NpgsqlRange<long> range => ("r:i64", EncodeRange(range)),
        NpgsqlRange<decimal> range => ("r:dec", EncodeRange(range)),
        NpgsqlRange<DateTime> range => ("r:dt", EncodeRange(range)),
        NpgsqlRange<DateOnly> range => ("r:d", EncodeRange(range)),
        // CLR array variance lets an sbyte[] match this pattern, so the arm checks the exact runtime type.
        byte[] bytes when bytes.GetType() == typeof(byte[]) => ("bytes", Convert.ToBase64String(bytes)),
        _ => EncodeJson(value),
    };

    // Element types of the arrays that are tagged. Keyed by exact type: array variance lets an unsigned or enum
    // array match its signed pattern.
    private static readonly ElementCodec[] ElementCodecs =
    [
        new ReferenceElement<string>("s"), new ReferenceElement<IPAddress>("ip"),
        new ReferenceElement<PhysicalAddress>("mac"), new ReferenceElement<BitArray>("bits"),
        new ReferenceElement<byte[]>("bytes"), new ReferenceElement<NpgsqlTsVector>("tsv"),
        new ReferenceElement<NpgsqlTsQuery>("tsq"),
        new ValueElement<bool>("b"), new ValueElement<short>("i16"), new ValueElement<int>("i32"),
        new ValueElement<long>("i64"), new ValueElement<uint>("u32"), new ValueElement<ulong>("u64"),
        new ValueElement<decimal>("dec"), new ValueElement<double>("f64"), new ValueElement<float>("f32"),
        new ValueElement<char>("c"), new ValueElement<Guid>("g"), new ValueElement<DateTime>("dt"),
        new ValueElement<DateTimeOffset>("dto"), new ValueElement<DateOnly>("d"), new ValueElement<TimeOnly>("t"),
        new ValueElement<TimeSpan>("ts"), new ValueElement<IPNetwork>("net"),
        new ValueElement<NpgsqlLogSequenceNumber>("lsn"), new ValueElement<NpgsqlTid>("tid"),
        new ValueElement<NpgsqlPath>("path"), new ValueElement<NpgsqlRange<int>>("r:i32"),
        new ValueElement<NpgsqlRange<long>>("r:i64"), new ValueElement<NpgsqlRange<decimal>>("r:dec"),
        new ValueElement<NpgsqlRange<DateTime>>("r:dt"), new ValueElement<NpgsqlRange<DateOnly>>("r:d"),
    ];

    private static readonly FrozenDictionary<Type, ElementCodec> ElementsByType =
        ElementCodecs.ToFrozenDictionary(e => e.ElementType);

    private static readonly FrozenDictionary<string, ElementCodec> ElementsByTag =
        ElementCodecs.ToFrozenDictionary(e => e.Tag, StringComparer.Ordinal);

    // Arrays of tagged scalars carry "a:<element-tag>" with one text per element; Nullable<T>[] arrays (how a
    // NULL element decodes under PerInstance array nullability) carry "an:<element-tag>" so null elements
    // survive the round-trip. Null for an array with no tagged element type (byte[] is a scalar, base64).
    private static ElementCodec? FindElement(Array array, out bool nullable)
    {
        var type = array.GetType().GetElementType()!;
        var underlying = Nullable.GetUnderlyingType(type);
        nullable = underlying is not null;
        return ElementsByType.GetValueOrDefault(underlying ?? type);
    }

    // The dimension lengths of a multidimensional array; null for a plain vector.
    private static string? EncodeLengths(Array array) => array.Rank == 1
        ? null
        : string.Join(',', Enumerable.Range(0, array.Rank).Select(array.GetLength));

    // Non-generic on purpose: boxing a null Nullable<T> yields a null reference, so one enumeration
    // handles T[], T?[], and reference-element arrays alike (row by row when multidimensional).
    private static string?[] EncodeArray(Array items)
    {
        var result = new string?[items.Length];
        var i = 0;
        foreach (var item in items)
        {
            result[i++] = item is null ? null : EncodeValue(item).Text;
        }
        return result;
    }

    private static string EncodeBits(BitArray bits) => string.Create(bits.Length, bits, static (span, b) =>
    {
        for (var i = 0; i < span.Length; i++)
        {
            span[i] = b[i] ? '1' : '0';
        }
    });

    private static string EncodePath(NpgsqlPath path) => (path.Open ? "o" : "c") + string.Concat(
        path.Select(p => string.Create(CultureInfo.InvariantCulture, $" {p.X:R},{p.Y:R}")));

    private static NpgsqlPath DecodePath(string text) => new(
        text.Split(' ').Skip(1).Select(point =>
        {
            var comma = point.IndexOf(',');
            return new NpgsqlPoint(
                double.Parse(point[..comma], CultureInfo.InvariantCulture),
                double.Parse(point[(comma + 1)..], CultureInfo.InvariantCulture));
        }).ToList(),
        open: text[0] == 'o');

    // "e" for an empty range, else "<bounds>|<lower>|<upper>": an inclusive flag per bound, and no text for an
    // infinite one. No bound type's text contains '|'.
    private static string EncodeRange<T>(NpgsqlRange<T> range) => range.IsEmpty
        ? "e"
        : (range.LowerBoundIsInclusive ? "[" : "(") + (range.UpperBoundIsInclusive ? "]" : ")") +
          "|" + (range.LowerBoundInfinite ? null : EncodeValue(range.LowerBound).Text) +
          "|" + (range.UpperBoundInfinite ? null : EncodeValue(range.UpperBound).Text);

    private static NpgsqlRange<T> DecodeRange<T>(string boundTag, string text) where T : struct
    {
        if (text == "e")
        {
            return NpgsqlRange<T>.Empty;
        }
        var parts = text.Split('|');
        return new NpgsqlRange<T>(
            Bound(parts[1]), parts[0][0] == '[', parts[1].Length == 0,
            Bound(parts[2]), parts[0][1] == ']', parts[2].Length == 0);

        T Bound(string bound) => bound.Length == 0 ? default : (T)DecodeValue(boundTag, bound)!;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Reflection-based serialization only runs when IsReflectionEnabledByDefault is true; trimmed hosts throw instead.")]
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "Reflection-based serialization only runs when IsReflectionEnabledByDefault is true; AOT hosts throw instead.")]
    private static (string Tag, string Text) EncodeJson(object value)
    {
        if (JsonSerializer.IsReflectionEnabledByDefault)
        {
            var type = value.GetType();
            Exception? failure = null;
            try
            {
                var json = JsonSerializer.Serialize(value, type);
                if (JsonSerializer.Deserialize(json, type) is { } copy && IsSame(value, copy, json))
                {
                    return ("j:" + type.AssemblyQualifiedName, json);
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }
            throw new NotSupportedException(
                $"Cannot spill a value of type '{type}': it has no explicit spill encoding and does not survive " +
                "JSON serialization. Drop the column from capture via the mapping's column selection (e.g. " +
                ".Map<T>().ConsumesAllExcept(e => e.Column)).", failure);
        }
        throw new NotSupportedException(
            $"Cannot spill a value of type '{value.GetType()}': reflection-based JSON serialization is disabled " +
            "(trimmed/NativeAOT host), and the type has no explicit spill encoding.");
    }

    // Structs and types with their own equality decide for themselves; collections compare by element, and a
    // class with neither by its JSON.
    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Reflection-based serialization only runs when IsReflectionEnabledByDefault is true; trimmed hosts throw instead.")]
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "Reflection-based serialization only runs when IsReflectionEnabledByDefault is true; AOT hosts throw instead.")]
    private static bool IsSame(object value, object copy, string? json)
    {
        if (value.Equals(copy))
        {
            return true;
        }
        if (value is ValueType)
        {
            return false;
        }
        if (value is IEnumerable values && copy is IEnumerable copies)
        {
            return values.Cast<object?>().SequenceEqual(copies.Cast<object?>(), ElementComparer.Instance);
        }
        return json is not null && json == JsonSerializer.Serialize(copy, copy.GetType());
    }

    private sealed class ElementComparer : IEqualityComparer<object?>
    {
        public static readonly ElementComparer Instance = new();

        public new bool Equals(object? x, object? y)
            => ReferenceEquals(x, y) || (x is not null && y is not null && IsSame(x, y, json: null));

        public int GetHashCode(object? value) => 0;
    }

    private static object? DecodeValue(string tag, string? text) => tag switch
    {
        "0" => null,
        "b" => text == "1",
        "u8" => byte.Parse(text!, CultureInfo.InvariantCulture),
        "i16" => short.Parse(text!, CultureInfo.InvariantCulture),
        "i32" => int.Parse(text!, CultureInfo.InvariantCulture),
        "i64" => long.Parse(text!, CultureInfo.InvariantCulture),
        "u32" => uint.Parse(text!, CultureInfo.InvariantCulture),
        "u64" => ulong.Parse(text!, CultureInfo.InvariantCulture),
        "dec" => decimal.Parse(text!, CultureInfo.InvariantCulture),
        "f64" => double.Parse(text!, CultureInfo.InvariantCulture),
        "f32" => float.Parse(text!, CultureInfo.InvariantCulture),
        "s" => text,
        "c" => text![0],
        "g" => Guid.ParseExact(text!, "D"),
        "dt" => DateTime.Parse(text!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        "dto" => DateTimeOffset.Parse(text!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        "d" => DateOnly.Parse(text!, CultureInfo.InvariantCulture),
        "t" => TimeOnly.Parse(text!, CultureInfo.InvariantCulture),
        "ts" => TimeSpan.ParseExact(text!, "c", CultureInfo.InvariantCulture),
        "ip" => IPAddress.Parse(text!),
        "mac" => PhysicalAddress.Parse(text!),
        "bits" => DecodeBits(text!),
        "bytes" => Convert.FromBase64String(text!),
        "net" => IPNetwork.Parse(text!),
#pragma warning disable CS0618 // The client-side parser is unreliable for user input; the text here is Npgsql's own.
        "tsv" => NpgsqlTsVector.Parse(text!),
        "tsq" => text!.Length == 0 ? new NpgsqlTsQueryEmpty() : NpgsqlTsQuery.Parse(text),
#pragma warning restore CS0618
        "lsn" => NpgsqlLogSequenceNumber.Parse(text!),
        "tid" when text!.Split(',') is [var block, var offset] => new NpgsqlTid(
            uint.Parse(block, CultureInfo.InvariantCulture), ushort.Parse(offset, CultureInfo.InvariantCulture)),
        "path" => DecodePath(text!),
        "r:i32" => DecodeRange<int>("i32", text!),
        "r:i64" => DecodeRange<long>("i64", text!),
        "r:dec" => DecodeRange<decimal>("dec", text!),
        "r:dt" => DecodeRange<DateTime>("dt", text!),
        "r:d" => DecodeRange<DateOnly>("d", text!),
        _ when tag.StartsWith("j:", StringComparison.Ordinal) => DecodeJson(tag, text!),
        _ => throw new InvalidOperationException($"Unknown spilled value tag '{tag}'."),
    };

    private static Array DecodeArray(string tag, string? lengths, string?[] items)
    {
        var nullable = tag.StartsWith("an:", StringComparison.Ordinal);
        var elementTag = tag[(nullable ? 3 : 2)..];
        return ElementsByTag.TryGetValue(elementTag, out var element)
            ? element.Decode(
                items, lengths?.Split(',').Select(l => int.Parse(l, CultureInfo.InvariantCulture)).ToArray(), nullable)
            : throw new InvalidOperationException($"Unknown spilled array element tag '{elementTag}'.");
    }

    private abstract class ElementCodec(Type elementType, string tag)
    {
        public Type ElementType { get; } = elementType;

        public string Tag { get; } = tag;

        /// <summary>Rebuild a vector, or a multidimensional array when <paramref name="lengths"/> is given.</summary>
        public abstract Array Decode(string?[] items, int[]? lengths, bool nullable);

        protected Array Fill<TItem>(string?[] items, int[]? lengths)
        {
            if (lengths is not null)
            {
                return FillDimensions<TItem>(items, lengths);
            }
            var result = new TItem[items.Length];
            for (var i = 0; i < items.Length; i++)
            {
                result[i] = Item<TItem>(items[i]);
            }
            return result;
        }

        private TItem Item<TItem>(string? text) => text is null ? default! : (TItem)DecodeValue(Tag, text)!;

        [UnconditionalSuppressMessage("AOT", "IL3050",
            Justification = "The decoder already created an array of this type and rank for the value being read back.")]
        private Array FillDimensions<TItem>(string?[] items, int[] lengths)
        {
            var result = Array.CreateInstance(typeof(TItem), lengths);
            var indices = new int[lengths.Length];
            foreach (var item in items)
            {
                result.SetValue(Item<TItem>(item), indices);
                for (var d = indices.Length - 1; d >= 0 && ++indices[d] == lengths[d]; d--)
                {
                    indices[d] = 0;
                }
            }
            return result;
        }
    }

    private sealed class ReferenceElement<T>(string tag) : ElementCodec(typeof(T), tag) where T : class
    {
        public override Array Decode(string?[] items, int[]? lengths, bool nullable) => Fill<T?>(items, lengths);
    }

    private sealed class ValueElement<T>(string tag) : ElementCodec(typeof(T), tag) where T : struct
    {
        public override Array Decode(string?[] items, int[]? lengths, bool nullable)
            => nullable ? Fill<T?>(items, lengths) : Fill<T>(items, lengths);
    }

    private static BitArray DecodeBits(string text)
    {
        var bits = new BitArray(text.Length);
        for (var i = 0; i < text.Length; i++)
        {
            bits[i] = text[i] == '1';
        }
        return bits;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Reflection-based deserialization only runs when IsReflectionEnabledByDefault is true; trimmed hosts throw instead.")]
    [UnconditionalSuppressMessage("AOT", "IL3050",
        Justification = "Reflection-based deserialization only runs when IsReflectionEnabledByDefault is true; AOT hosts throw instead.")]
    private static object? DecodeJson(string tag, string text)
    {
        if (JsonSerializer.IsReflectionEnabledByDefault)
        {
            var typeName = tag[2..];
            var type = Type.GetType(typeName)
                ?? throw new InvalidOperationException($"Cannot resolve spilled value type '{typeName}'.");
            return JsonSerializer.Deserialize(text, type);
        }
        throw new NotSupportedException(
            "Cannot read a reflection-serialized spilled value: reflection-based JSON serialization is disabled " +
            "(trimmed/NativeAOT host).");
    }

    private sealed record SpillColumn(string Name, bool Toast, string? Tag, string? Text, string?[]? Items);

    private sealed record SpillRow(string Schema, string Table, uint RelationId, int Action, SpillColumn[] New, SpillColumn[]? Old);

    [JsonSerializable(typeof(SpillRow))]
    [JsonSourceGenerationOptions(DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
    private sealed partial class SpillJsonContext : JsonSerializerContext;
}
