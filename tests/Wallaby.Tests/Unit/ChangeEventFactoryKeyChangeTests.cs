using System.Diagnostics.CodeAnalysis;
using Wallaby.Abstractions;
using Wallaby.Internal.Pipeline;
using Wallaby.Model;
using Wallaby.Providers;

namespace Wallaby.Tests.Unit;

/// <summary>
/// An update that changes the primary key becomes the delete of the old key followed by the update; any other
/// update carries the row it replaced when the wire did.
/// </summary>
public class ChangeEventFactoryKeyChangeTests
{
    private sealed class Row;

    private static readonly CapturedColumn Id = new() { PropertyName = "Id", ColumnName = "id", ClrType = typeof(int) };

    private static readonly WallabyModel Model = new([new CapturedTable
    {
        EntityClrType = typeof(Row), Schema = "public", TableName = "rows", Columns = [Id], PrimaryKey = [Id],
    }]);

    private sealed class Materializer : IRowMaterializer
    {
        public bool TryMaterialize(RawChange change, [NotNullWhen(true)] out MaterializedRow? row)
        {
            var values = change.Action == ChangeAction.Delete ? change.OldValues! : change.NewValues;
            if (values.Any(c => c.IsUnchangedToast))
            {
                throw new UnavailableValueException(change.Schema, change.TableName, "body", "toasted");
            }
            var record = values.ToDictionary(c => c.ColumnName, c => c.Value);
            row = new MaterializedRow(change.Action, Entity: null, record, Changes: null, [record["id"]!], typeof(Row));
            return true;
        }
    }

    private sealed class RowGone : IRowReselector
    {
        public ValueTask<RawChange?> ReselectAsync(RawChange change, CancellationToken ct) => ValueTask.FromResult<RawChange?>(null);
    }

    private static RawColumn[] Tuple(int? id, string? body)
        => [new() { ColumnName = "id", Value = id }, new() { ColumnName = "body", Value = body }];

    private static async Task<List<ChangeEvent>> EventsAsync(IReadOnlyList<RawColumn> current, IReadOnlyList<RawColumn>? old)
    {
        var events = new List<ChangeEvent>();
        await new ChangeEventFactory(new Materializer(), new RowGone(), model: Model).AppendAsync(
            new RawChange
            {
                RelationId = 1, Schema = "public", TableName = "rows", Action = ChangeAction.Update,
                NewValues = current, OldValues = old, CommitLsn = 42, CommitIdx = 7,
            },
            events, CancellationToken.None);
        return events;
    }

    [Test]
    public async Task A_changed_key_deletes_the_old_one_first()
    {
        // REPLICA IDENTITY DEFAULT: the old tuple holds the key and nulls.
        var events = await EventsAsync(Tuple(2, "b"), Tuple(1, null));

        events.Select(e => (e.Action, e.Key.ToString())).ShouldBe([(ChangeAction.Delete, "1"), (ChangeAction.Update, "2")]);
        events[0].IsReplacedRow.ShouldBeTrue();
        events[0].Metadata.ShouldBe(events[1].Metadata with { Action = ChangeAction.Delete });
        events[1].ReplacedRow.ShouldBeNull();
    }

    [Test]
    public async Task The_old_key_is_deleted_even_when_the_new_row_is_gone()
    {
        var events = await EventsAsync(
            [new RawColumn { ColumnName = "id", Value = 2 }, new RawColumn { ColumnName = "body", IsUnchangedToast = true }],
            Tuple(1, null));

        events.ShouldHaveSingleItem().Action.ShouldBe(ChangeAction.Delete);
    }

    [Test]
    public async Task An_unchanged_key_carries_the_replaced_row()
    {
        var change = (await EventsAsync(Tuple(1, "b"), Tuple(1, "a"))).ShouldHaveSingleItem();

        change.Action.ShouldBe(ChangeAction.Update);
        change.ReplacedRow!.Value!.Action.ShouldBe(ChangeAction.Delete);
        change.ReplacedRow.Value.Record["body"].ShouldBe("a");
    }

    [Test]
    public async Task An_old_row_without_its_key_is_ignored()
    {
        // REPLICA IDENTITY USING INDEX: the old tuple holds the index columns only.
        (await EventsAsync(Tuple(2, "b"), Tuple(null, "a"))).ShouldHaveSingleItem().ReplacedRow.ShouldBeNull();
        (await EventsAsync(Tuple(1, "b"), old: null)).ShouldHaveSingleItem().ReplacedRow.ShouldBeNull();
    }
}
