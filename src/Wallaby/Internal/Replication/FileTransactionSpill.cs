using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Npgsql;
using Wallaby.Abstractions;
using Wallaby.Model;

namespace Wallaby.Internal.Replication;

/// <summary>
/// Disk-backed <see cref="ITransactionSpill"/>: one append-only file per xid under a directory, each change
/// written as a length-prefixed <see cref="SpillCodec"/> record. Zero source-DB load, but needs a writable
/// path. Opt in via <c>SpillToDisk</c>; the database backend is the default.
/// </summary>
internal sealed class FileTransactionSpill : ITransactionSpill
{
    private readonly string _directory;
    private readonly Dictionary<uint, FileStream> _writers = [];

    // In-memory only: spill files never survive a session (ClearAsync runs before streaming appends).
    private readonly Dictionary<uint, SpillState> _spills = [];

    public FileTransactionSpill(string directory)
    {
        _directory = directory;
        Directory.CreateDirectory(_directory);
    }

    /// <summary>
    /// The folder for one slot of one database below <paramref name="root"/>. Slot names are only unique per
    /// server, so installations sharing a root (e.g. the OS temp path) must not see each other's files.
    /// </summary>
    public static string ScopedDirectory(string root, string connectionString, string slotName)
    {
        var source = new NpgsqlConnectionStringBuilder(connectionString);
        var identity = $"{source.Host}|{source.Port}|{source.Database ?? source.Username}";
        var hash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(identity)));
        return Path.Combine(root, $"{slotName}-{hash[..12]}");
    }

    private string PathFor(uint xid) => Path.Combine(_directory, $"{xid}.spill");

    public async ValueTask AppendAsync(uint xid, uint subxid, RawChange change, CancellationToken ct)
    {
        if (!_writers.TryGetValue(xid, out var writer))
        {
            writer = new FileStream(PathFor(xid), FileMode.Create, FileAccess.Write, FileShare.None, 64 * 1024, useAsync: true);
            _writers[xid] = writer;
        }

        if (!_spills.TryGetValue(xid, out var state))
        {
            state = new SpillState();
            _spills[xid] = state;
        }
        state.SubxidStarts.TryAdd(subxid, (writer.Position, state.Count));

        var payload = SpillCodec.Encode(change);
        var length = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(length, payload.Length);
        await writer.WriteAsync(length, ct);
        await writer.WriteAsync(payload, ct);
        state.Count++;
    }

    public async IAsyncEnumerable<RawChange> ReadAsync(
        uint xid, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (_writers.Remove(xid, out var writer))
        {
            await writer.DisposeAsync();   // flush + close before reading back
        }

        if (!_spills.TryGetValue(xid, out var state))
        {
            yield break;
        }

        var path = PathFor(xid);
        if (!File.Exists(path))
        {
            throw Incomplete(xid, 0, state.Count);
        }

        var count = 0L;
        await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.None, 64 * 1024, useAsync: true);
        var lengthBuffer = new byte[4];
        while (true)
        {
            if (!await ReadExactlyAsync(stream, lengthBuffer, ct))
            {
                break; // clean EOF
            }
            var length = BinaryPrimitives.ReadInt32LittleEndian(lengthBuffer);
            var payload = new byte[length];
            if (!await ReadExactlyAsync(stream, payload, ct))
            {
                break; // EOF right after the length prefix (no payload bytes); a partial payload throws
            }
            yield return SpillCodec.Decode(payload);
            count++;
        }

        if (count != state.Count)
        {
            throw Incomplete(xid, count, state.Count);
        }
    }

    private InvalidOperationException Incomplete(uint xid, long count, long expected) => new(
        $"Spill read-back for xid {xid} returned {count} of {expected} buffered changes; a file under " +
        $"'{_directory}' was modified externally (e.g. another node cleared it during a leadership handover). " +
        "Failing the transaction so nothing partial is delivered; the slot re-streams it.");

    public async ValueTask DiscardAsync(uint xid, CancellationToken ct)
    {
        _spills.Remove(xid);
        if (_writers.Remove(xid, out var writer))
        {
            await writer.DisposeAsync();
        }
        Delete(PathFor(xid));
    }

    public async ValueTask DiscardSubtransactionAsync(uint xid, uint subxid, CancellationToken ct)
    {
        // No recorded start means the subtransaction spilled nothing (or no spill exists at all).
        if (!_spills.TryGetValue(xid, out var state)
            || !state.SubxidStarts.TryGetValue(subxid, out var start)
            || !_writers.TryGetValue(xid, out var writer))
        {
            return;
        }

        await writer.FlushAsync(ct);
        writer.SetLength(start.Offset);  // Position clamps to the new length; later appends continue from here

        // Everything at/after the truncation point belonged to the aborted subtransaction or one nested in it.
        state.Count = start.Count;
        foreach (var (sub, other) in state.SubxidStarts)
        {
            if (other.Offset >= start.Offset)
            {
                state.SubxidStarts.Remove(sub);
            }
        }
    }

    public ValueTask ClearAsync(CancellationToken ct)
    {
        foreach (var writer in _writers.Values)
        {
            writer.Dispose();
        }
        _writers.Clear();
        _spills.Clear();
        if (Directory.Exists(_directory))
        {
            foreach (var file in Directory.EnumerateFiles(_directory, "*.spill"))
            {
                Delete(file);
            }
        }
        return ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var writer in _writers.Values)
        {
            await writer.DisposeAsync();
        }
        _writers.Clear();
        _spills.Clear();
    }

    private static async Task<bool> ReadExactlyAsync(Stream stream, byte[] buffer, CancellationToken ct)
    {
        var read = 0;
        while (read < buffer.Length)
        {
            var n = await stream.ReadAsync(buffer.AsMemory(read), ct);
            if (n == 0)
            {
                return read == 0 ? false : throw new EndOfStreamException("Truncated spill record.");
            }
            read += n;
        }
        return true;
    }

    private static void Delete(string path)
    {
        try { File.Delete(path); }
        catch (FileNotFoundException) { }
        catch (DirectoryNotFoundException) { }
    }

    private sealed class SpillState
    {
        /// <summary>Records currently in the file.</summary>
        public long Count { get; set; }

        /// <summary>Where each (sub)transaction's first change went: the truncation point when it aborts.</summary>
        public Dictionary<uint, (long Offset, long Count)> SubxidStarts { get; } = [];
    }
}
