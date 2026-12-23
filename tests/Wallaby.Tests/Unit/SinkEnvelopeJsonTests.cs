using System.Dynamic;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Wallaby.Sinks;

namespace Wallaby.Tests.Unit;

/// <summary>Document values must reach every sink as the JSON shape a consumer would expect of their CLR type.</summary>
public class SinkEnvelopeJsonTests
{
    private static string Write(object? value)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            SinkEnvelopeJson.WriteDocument(
                writer, new Dictionary<string, object?> { ["v"] = value }, "doc-1", serializerOptions: null);
        }
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    [Test]
    public void Typed_dictionaries_are_objects()
    {
        Write(new Dictionary<string, string> { ["a"] = "x" }).ShouldBe("""{"v":{"a":"x"}}""");
        Write(new SortedDictionary<string, int> { ["a"] = 1, ["b"] = 2 }).ShouldBe("""{"v":{"a":1,"b":2}}""");
        Write(new Dictionary<string, List<int>> { ["a"] = [1, 2] }).ShouldBe("""{"v":{"a":[1,2]}}""");
        Write(new Dictionary<string, string>()).ShouldBe("""{"v":{}}""");
    }

    [Test]
    public void Non_string_keys_use_the_serializer()
        => Write(new Dictionary<int, string> { [7] = "x" }).ShouldBe("""{"v":{"7":"x"}}""");

    [Test]
    public void Expando_objects_are_objects()
    {
        dynamic expando = new ExpandoObject();
        expando.a = 1;
        Write((object)expando).ShouldBe("""{"v":{"a":1}}""");
    }

    [Test]
    public void Json_nodes_keep_their_shape()
    {
        Write(JsonNode.Parse("""{"a":{"b":[1,null]}}""")).ShouldBe("""{"v":{"a":{"b":[1,null]}}}""");
        Write(JsonNode.Parse("[1,2]")).ShouldBe("""{"v":[1,2]}""");
    }

    [Test]
    public void Non_finite_numbers_are_null()
    {
        Write(double.NaN).ShouldBe("""{"v":null}""");
        Write(float.PositiveInfinity).ShouldBe("""{"v":null}""");
        Write(new[] { 1.5, double.NegativeInfinity }).ShouldBe("""{"v":[1.5,null]}""");
        Write(new ReadOnlyMemory<float>([1f, float.NaN])).ShouldBe("""{"v":[1,null]}""");
    }
}
