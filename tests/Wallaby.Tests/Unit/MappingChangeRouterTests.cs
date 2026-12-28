using Wallaby.Abstractions;
using Wallaby.Internal.Pipeline;
using Wallaby.Providers;

namespace Wallaby.Tests.Unit;

/// <summary>
/// Routing semantics for a single batch (one transaction's changes, or one dispatched slice). The key
/// invariant: a key that appears multiple times in the batch must resolve to its <em>last</em> action in
/// commit order — exactly one routed record per key, never both an upsert and a deletion.
/// </summary>
public class MappingChangeRouterTests
{
    private sealed class Doc;

    /// <summary>A transform that always throws — to exercise the halt-on-transform-failure behavior.</summary>
    private sealed class ThrowingTransform : IWallabyTransformInvoker
    {
        public Task<IReadOnlyDictionary<DocumentKey, WallabyDocument?>> InvokeAsync(
            object session, IReadOnlyList<ChangeEvent> changes, CancellationToken ct)
            => throw new InvalidOperationException("boom");
    }

    private static MappingChangeRouter Router(IWallabyTransformInvoker? transform = null)
        => new([TestChanges.Mapping(typeof(Doc), transform ?? new RecordingTransform(), new FakeSessionProvider())]);

    private static ChangeEvent Change(ChangeAction action, int id) => TestChanges.Change(typeof(Doc), id, action);

    [Test]
    public async Task Insert_then_delete_of_one_key_routes_a_single_deletion()
    {
        var routed = await Router().RouteAsync(
            [Change(ChangeAction.Insert, 1), Change(ChangeAction.Delete, 1)], CancellationToken.None);

        routed.Count.ShouldBe(1);
        routed[0].Record.IsDeletion.ShouldBeTrue();
    }

    [Test]
    public async Task Update_then_delete_of_one_key_routes_a_single_deletion()
    {
        var routed = await Router().RouteAsync(
            [Change(ChangeAction.Update, 1), Change(ChangeAction.Delete, 1)], CancellationToken.None);

        routed.Count.ShouldBe(1);
        routed[0].Record.IsDeletion.ShouldBeTrue();
    }

    [Test]
    public async Task Delete_then_reinsert_of_one_key_routes_a_single_upsert()
    {
        var routed = await Router().RouteAsync(
            [Change(ChangeAction.Delete, 1), Change(ChangeAction.Insert, 1)], CancellationToken.None);

        routed.Count.ShouldBe(1);
        routed[0].Record.IsDeletion.ShouldBeFalse();
    }

    [Test]
    public async Task Two_mappings_of_an_entity_on_one_sink_route_a_record_per_destination()
    {
        var mapping = TestChanges.Mapping(typeof(Doc), new RecordingTransform(), new FakeSessionProvider());
        var router = new MappingChangeRouter([mapping, mapping with { Destination = "other" }]);

        var routed = await router.RouteAsync(
            [Change(ChangeAction.Insert, 1), Change(ChangeAction.Delete, 2)], CancellationToken.None);

        routed.Select(r => (r.SinkName, r.Record.Destination, r.Record.IsDeletion)).ShouldBe(
        [
            ("sink", "dest", false), ("sink", "dest", true),
            ("sink", "other", false), ("sink", "other", true),
        ]);
    }

    [Test]
    public async Task Byte_array_keys_collapse_by_content()
    {
        var routed = await Router().RouteAsync(
            [ByteKeyChange(ChangeAction.Update), ByteKeyChange(ChangeAction.Delete)], CancellationToken.None);

        routed.Count.ShouldBe(1);
        routed[0].Record.IsDeletion.ShouldBeTrue();
    }

    // A fresh array per change, as the decoder produces for a bytea key.
    private static ChangeEvent ByteKeyChange(ChangeAction action)
        => new(action, new ChangeMetadata("public", "t", action, DateTimeOffset.UtcNow, 1, 0, IsBackfill: false),
            Entity: null, new Dictionary<string, object?>(), Changes: null, [new byte[] { 1, 2 }])
        {
            EntityClrType = typeof(Doc),
        };

    [Test]
    public async Task Distinct_keys_are_routed_independently()
    {
        var routed = await Router().RouteAsync(
            [Change(ChangeAction.Insert, 1), Change(ChangeAction.Delete, 2)], CancellationToken.None);

        routed.Count.ShouldBe(2);
        routed.Count(r => r.Record.IsDeletion).ShouldBe(1);
        routed.Count(r => !r.Record.IsDeletion).ShouldBe(1);
    }

    [Test]
    public async Task Records_are_emitted_in_commit_order()
    {
        var routed = await Router().RouteAsync(
            [Change(ChangeAction.Insert, 1), Change(ChangeAction.Delete, 2), Change(ChangeAction.Update, 3)],
            CancellationToken.None);

        routed.Select(r => (r.Record.DocumentId, r.Record.IsDeletion))
            .ShouldBe([("1", false), ("2", true), ("3", false)]);
    }

    [Test]
    public async Task Transform_failure_always_halts()
    {
        var router = Router(new ThrowingTransform());

        await Should.ThrowAsync<InvalidOperationException>(
            async () => await router.RouteAsync([Change(ChangeAction.Insert, 1)], CancellationToken.None));
    }

    private static MappingChangeRouter KeyedRouter(Func<ChangeEvent, string> documentId)
        => new([TestChanges.Mapping(typeof(Doc), new RecordingTransform(), new FakeSessionProvider()) with
        {
            DocumentIdSelector = documentId,
        }]);

    [Test]
    public async Task Custom_id_shared_by_a_deleted_and_an_inserted_row_routes_the_later_upsert()
    {
        var routed = await KeyedRouter(_ => "shared").RouteAsync(
            [Change(ChangeAction.Delete, 1), Change(ChangeAction.Insert, 2)], CancellationToken.None);

        var record = routed.ShouldHaveSingleItem().Record;
        record.DocumentId.ShouldBe("shared");
        record.IsDeletion.ShouldBeFalse();
        record.Document!["id"].ShouldBe("2");
    }

    [Test]
    public async Task Custom_id_shared_by_an_inserted_and_a_deleted_row_routes_the_later_deletion()
    {
        var routed = await KeyedRouter(_ => "shared").RouteAsync(
            [Change(ChangeAction.Insert, 2), Change(ChangeAction.Delete, 1)], CancellationToken.None);

        var record = routed.ShouldHaveSingleItem().Record;
        record.DocumentId.ShouldBe("shared");
        record.IsDeletion.ShouldBeTrue();
    }

    [Test]
    public async Task Distinct_custom_ids_are_routed_independently()
    {
        var routed = await KeyedRouter(c => $"doc-{c.Key}").RouteAsync(
            [Change(ChangeAction.Delete, 1), Change(ChangeAction.Insert, 2), Change(ChangeAction.Update, 3)],
            CancellationToken.None);

        routed.Select(r => r.Record.DocumentId).ShouldBe(["doc-1", "doc-2", "doc-3"], ignoreOrder: true);
    }

    // ---- rows moving to another document ----

    // The row's document id travels in the entity; an update names the id it replaced.
    private static ChangeEvent Row(ChangeAction action, int key, string id, string? replaced = null)
    {
        ChangeEvent Of(ChangeAction a, string value) => TestChanges.Change(typeof(Doc), key, a) with { Entity = value };
        var change = Of(action, id);
        change.ReplacedRow = replaced is null ? null : new Lazy<ChangeEvent?>(() => Of(ChangeAction.Delete, replaced));
        return change;
    }

    private static MappingChangeRouter EntityKeyedRouter() => KeyedRouter(c => (string?)c.Entity is { Length: > 0 } id
        ? id
        : throw new InvalidOperationException("no id"));

    private static async Task<IEnumerable<(string, bool)>> RouteRowsAsync(params ChangeEvent[] changes)
        => (await EntityKeyedRouter().RouteAsync(changes, CancellationToken.None))
            .Select(r => (r.Record.DocumentId, r.Record.IsDeletion));

    [Test]
    public async Task A_changed_custom_id_deletes_the_document_under_the_old_one()
    {
        (await RouteRowsAsync(Row(ChangeAction.Update, 1, "new", replaced: "old")))
            .ShouldBe([("old", true), ("new", false)]);
    }

    [Test]
    public async Task An_unchanged_custom_id_deletes_nothing()
    {
        (await RouteRowsAsync(Row(ChangeAction.Update, 1, "same", replaced: "same"))).ShouldBe([("same", false)]);
    }

    [Test]
    public async Task Every_id_a_row_had_within_the_batch_is_deleted()
    {
        (await RouteRowsAsync(
                Row(ChangeAction.Update, 1, "b", replaced: "a"),
                Row(ChangeAction.Update, 1, "c", replaced: "b")))
            .ShouldBe([("a", true), ("b", true), ("c", false)]);

        (await RouteRowsAsync(Row(ChangeAction.Delete, 1, "a"), Row(ChangeAction.Insert, 1, "b")))
            .ShouldBe([("a", true), ("b", false)]);
    }

    [Test]
    public async Task An_old_id_another_row_took_over_in_the_batch_is_kept()
    {
        // In either order: rows 1 and 2 swap ids.
        (await RouteRowsAsync(
                Row(ChangeAction.Update, 1, "b", replaced: "a"),
                Row(ChangeAction.Update, 2, "a", replaced: "b")))
            .ShouldBe([("b", false), ("a", false)]);
    }

    [Test]
    public async Task An_old_row_that_never_had_an_id_does_not_halt_the_update()
    {
        (await RouteRowsAsync(Row(ChangeAction.Update, 1, "new", replaced: ""))).ShouldBe([("new", false)]);
        (await RouteRowsAsync(
                Row(ChangeAction.Delete, 1, "") with { IsReplacedRow = true },
                Row(ChangeAction.Update, 2, "new")))
            .ShouldBe([("new", false)]);

        // A real delete still halts.
        await Should.ThrowAsync<InvalidOperationException>(() => RouteRowsAsync(Row(ChangeAction.Delete, 1, "")));
    }

    [Test]
    public async Task A_changed_scope_deletes_the_document_from_the_old_destination()
    {
        var router = new MappingChangeRouter(
        [
            TestChanges.Mapping(typeof(Doc), new RecordingTransform(), new FakeSessionProvider(), c => c.Entity) with
            {
                DestinationSelector = scope => $"docs-{scope}",
            },
        ]);

        var routed = await router.RouteAsync([Row(ChangeAction.Update, 1, "b", replaced: "a")], CancellationToken.None);

        routed.Select(r => (r.Record.Destination, r.Record.DocumentId, r.Record.IsDeletion))
            .ShouldBe([("docs-a", "1", true), ("docs-b", "1", false)]);
    }

    private sealed class OtherDoc;

    [Test]
    public async Task Interleaved_entity_types_route_in_first_occurrence_order()
    {
        var router = new MappingChangeRouter(
        [
            TestChanges.Mapping(typeof(Doc), new RecordingTransform(), new FakeSessionProvider()),
            TestChanges.Mapping(typeof(OtherDoc), new RecordingTransform(), new FakeSessionProvider()),
        ]);

        var routed = await router.RouteAsync(
            [
                Change(ChangeAction.Insert, 1),
                TestChanges.Change(typeof(OtherDoc), 2),
                Change(ChangeAction.Insert, 3),
                TestChanges.Change(typeof(OtherDoc), 4),
            ],
            CancellationToken.None);

        routed.Select(r => r.Record.DocumentId).ShouldBe(["1", "3", "2", "4"]);
    }

    [Test]
    public async Task Scoped_changes_are_emitted_in_commit_order()
    {
        var router = new MappingChangeRouter(
            [TestChanges.Mapping(typeof(Doc), new RecordingTransform(), new FakeSessionProvider(), ScopeOf)]);

        var routed = await router.RouteAsync(
            [
                Change(ChangeAction.Delete, 9),
                Change(ChangeAction.Insert, 1), // scope "A"
                Change(ChangeAction.Insert, 2), // scope null
                Change(ChangeAction.Insert, 3), // scope "B"
                Change(ChangeAction.Insert, 4), // scope "A"
            ],
            CancellationToken.None);

        routed.Select(r => r.Record.DocumentId).ShouldBe(["9", "1", "2", "3", "4"]);
        routed[0].Record.IsDeletion.ShouldBeTrue();
    }

    [Test]
    public async Task Same_scope_changes_share_one_session_lease()
    {
        var sessions = new FakeSessionProvider(isScoped: true);
        var router = new MappingChangeRouter(
            [TestChanges.Mapping(typeof(Doc), new RecordingTransform(), sessions, ScopeOf)]);

        await router.RouteAsync(
            [Change(ChangeAction.Insert, 1), Change(ChangeAction.Insert, 4), Change(ChangeAction.Insert, 3)],
            CancellationToken.None);

        // ids 1 and 4 share scope "A"; id 3 is scope "B".
        sessions.Leases.ShouldBe(2);
        sessions.Disposals.ShouldBe(2);
    }

    private static object? ScopeOf(ChangeEvent change) => (int)change.Entity! switch
    {
        1 or 4 => "A",
        3 => "B",
        _ => null,
    };
}
