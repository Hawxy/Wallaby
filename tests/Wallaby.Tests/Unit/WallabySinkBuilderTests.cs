using Microsoft.Extensions.DependencyInjection;
using Wallaby.Abstractions;
using Wallaby.DependencyInjection;
using Wallaby.Internal;

namespace Wallaby.Tests.Unit;

/// <summary>
/// Chain mechanics of the sink-scoped builder: sink registration returns a scope for attaching entity
/// mappings, and both continuation paths hand back the parent <see cref="WallabyBuilder"/>.
/// </summary>
public class WallabySinkBuilderTests
{
    private sealed class Doc { public int Id { get; set; } }

    private static (WallabyBuilder Builder, WallabySinkBuilder Sink) BuilderWithSink()
    {
        var builder = new WallabyBuilder(new ServiceCollection());
        var sink = builder.AddDelegateSink("sink", (_, _) => Task.FromResult(DeliveryResult.Success));
        return (builder, sink);
    }

    [Test]
    public void WithMappings_returns_the_parent_builder()
    {
        var (builder, sink) = BuilderWithSink();

        sink.WithMappings(_ => { }).ShouldBeSameAs(builder);
    }

    [Test]
    public void The_Wallaby_property_continues_the_chain_without_mappings()
    {
        var (builder, sink) = BuilderWithSink();

        sink.Wallaby.ShouldBeSameAs(builder);
    }

    [Test]
    public void An_entity_maps_several_times_in_one_sink_under_distinct_destinations()
    {
        var (_, sink) = BuilderWithSink();

        // Also across separate WithMappings calls: they extend the same sink.
        sink.WithMappings(s => s.Map<Doc>().ToDestination("a"));
        sink.WithMappings(s => s.Map<Doc>().ToDestination("b"));
        sink.WithMappings(s => s.Map<Doc>());

        sink.Registration.Mappings.Count.ShouldBe(3);
        Should.NotThrow(() => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: null));
    }

    [Test]
    public void Two_mappings_of_an_entity_to_the_same_destination_fail()
    {
        var (_, sink) = BuilderWithSink();
        sink.WithMappings(s =>
        {
            s.Map<Doc>().ToDestination("a");
            s.Map<Doc>().ToDestination("a");
        });

        var ex = Should.Throw<WallabyConfigurationException>(
            () => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: null));
        ex.Message.ShouldContain("'sink'");
        ex.Message.ShouldContain("destination 'a'");
    }

    [Test]
    public void Two_mappings_of_an_entity_without_a_destination_fail()
    {
        var (_, sink) = BuilderWithSink();
        sink.WithMappings(s =>
        {
            s.Map<Doc>();
            s.Map<Doc>();
        });

        var ex = Should.Throw<WallabyConfigurationException>(
            () => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: null));
        ex.Message.ShouldContain("default destination");
    }

    [Test]
    public void A_mapping_without_a_destination_collides_with_one_naming_the_sink_default()
    {
        var (_, sink) = BuilderWithSink();
        sink.WithMappings(s =>
        {
            s.Map<Doc>();
            s.Map<Doc>().ToDestination("docs");
        });

        Should.NotThrow(() => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: null));
        var ex = Should.Throw<WallabyConfigurationException>(
            () => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: "docs"));
        ex.Message.ShouldContain("destination 'docs'");
    }

    [Test]
    public void A_scoped_destination_cannot_share_a_sink_with_another_mapping_of_its_entity()
    {
        var (_, sink) = BuilderWithSink();
        sink.WithMappings(s =>
        {
            s.Map<Doc>().ToDestination("a");
            s.Map<Doc>().ScopedBy((ChangeEvent _) => (object?)1).ScopedDestination(key => $"docs-{key}");
        });

        var ex = Should.Throw<WallabyConfigurationException>(
            () => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: null));
        ex.Message.ShouldContain("ScopedDestination");
    }

    [Test]
    public void Different_entities_may_share_a_destination()
    {
        var (_, sink) = BuilderWithSink();
        sink.WithMappings(s =>
        {
            s.Map<Doc>().ToDestination("a");
            s.Map<OtherDoc>().ToDestination("a");
        });

        Should.NotThrow(() => SinkDestinations.ValidateDistinct(sink.Registration, defaultDestination: null));
    }

    private sealed class DocMapping : IWallabyEntityMapping<Doc>
    {
        public static EntityMapBuilder<Doc>? LastMap;
        public void Configure(EntityMapBuilder<Doc> map) => LastMap = map;
    }

    [Test]
    public void Apply_maps_the_entity_and_runs_the_configuration()
    {
        var (_, sink) = BuilderWithSink();
        DocMapping.LastMap = null;

        sink.WithMappings(s => s.Apply<DocMapping>());

        DocMapping.LastMap.ShouldNotBeNull();
        sink.Registration.Mappings.ShouldHaveSingleItem().EntityClrType.ShouldBe(typeof(Doc));
    }

    private sealed class OtherDoc { public int Id { get; set; } }

    private sealed class DelegatingMapping(Action<EntityMapBuilder<OtherDoc>> configure) : IWallabyEntityMapping<OtherDoc>
    {
        public void Configure(EntityMapBuilder<OtherDoc> map) => configure(map);
    }

    [Test]
    public void Apply_chains_and_accepts_configured_instances()
    {
        var (_, sink) = BuilderWithSink();
        var applied = false;

        sink.WithMappings(s => s
            .Apply<ChainedDocMapping>()
            .Apply(new DelegatingMapping(_ => applied = true)));

        applied.ShouldBeTrue();
        ChainedDocMapping.Applied.ShouldBeTrue();
    }

    private sealed class ChainedDocMapping : IWallabyEntityMapping<Doc>
    {
        public static bool Applied;
        public void Configure(EntityMapBuilder<Doc> map) => Applied = true;
    }

    [Test]
    public void Apply_rejects_a_null_mapping()
    {
        var (_, sink) = BuilderWithSink();

        sink.WithMappings(s => Should.Throw<ArgumentNullException>(() => s.Apply(null!)));
    }
}
