namespace Wallaby.Client;

/// <summary>
/// Thrown when an operation is refused because the installation is suspended, or a suspension is under
/// way. Resume first, or skip the operation if the suspension already achieves what it was for.
/// </summary>
public sealed class WallabySuspendedException : InvalidOperationException
{
    internal WallabySuspendedException(string message, WallabyControlState state)
        : base(message)
    {
        State = state;
    }

    /// <summary>The control-plane state that refused the operation.</summary>
    public WallabyControlState State { get; }
}
