using Wallaby.Internal.Backfill;

namespace Wallaby.Tests.Unit;

/// <summary>
/// The per-table composite backfill version: any mapping's version bump must change it, while
/// declaration order and duplicate declarations must not.
/// </summary>
public class BackfillVersioningTests
{
    [Test]
    public void No_declared_versions_compose_to_null()
    {
        BackfillVersioning.Compose([]).ShouldBeNull();
    }

    [Test]
    public void A_single_version_passes_through_unchanged()
    {
        BackfillVersioning.Compose(["v1"]).ShouldBe("v1");
    }

    [Test]
    public void Composition_is_order_insensitive_and_dedupes()
    {
        BackfillVersioning.Compose(["v2", "v1", "v2"]).ShouldBe("v1+v2");
        BackfillVersioning.Compose(["v1", "v2"]).ShouldBe("v1+v2");
    }

    [Test]
    public void Bumping_one_mappings_version_changes_the_composite()
    {
        BackfillVersioning.Compose(["v1", "v2"]).ShouldNotBe(BackfillVersioning.Compose(["v1", "v3"]));
    }

    [Test]
    public void Moving_to_a_version_another_destination_has_is_a_change()
    {
        var before = BackfillVersioning.ByTarget([Mapping("a", "v1"), Mapping("b", "v2")]);
        var after = BackfillVersioning.ByTarget([Mapping("a", "v2"), Mapping("b", "v2")]);

        before["search/a"].ShouldBe("v1");
        after["search/a"].ShouldBe("v2");
        after["search/b"].ShouldBe(before["search/b"]);
    }

    [Test]
    public void Mappings_sharing_a_destination_each_contribute_their_version()
    {
        string? Version(params string?[] versions)
            => BackfillVersioning.ByTarget(versions.Select(v => Mapping("a", v)))["search/a"];

        Version("v2", null, "v1", "v2").ShouldBe("v1+v2+v2");
        Version("v1", "v1", "v2").ShouldNotBe(Version("v1", "v2", "v2"));
        Version([null]).ShouldBeNull();
    }

    private static BackfillMapping Mapping(string destination, string? version)
        => new(new SinkPurgeTarget("search", destination, Scoped: false), version, PurgeOnVersionChange: false);
}
