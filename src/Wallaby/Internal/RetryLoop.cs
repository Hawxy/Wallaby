namespace Wallaby.Internal;

/// <summary>Whether a <see cref="RetryLoop"/> runs another pass.</summary>
internal enum LoopStep
{
    Continue,
    Done,
}

/// <summary>
/// The shared shape of the long-running loops: one pass of work, repeated until it reports
/// <see cref="LoopStep.Done"/> or the token is cancelled, with a failed pass reported and paced.
/// </summary>
internal static class RetryLoop
{
    /// <summary>
    /// Run <paramref name="pass"/> repeatedly. <paramref name="onFailure"/> reports a failed pass and
    /// returns the pause before the next one. Cancellation ends the loop without throwing and is never
    /// reported; an <see cref="OperationCanceledException"/> from any other source is a failure.
    /// </summary>
    public static async Task RunAsync(
        Func<CancellationToken, Task<LoopStep>> pass, Func<Exception, TimeSpan> onFailure, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (await pass(ct) == LoopStep.Done)
                {
                    return;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                await PauseAsync(onFailure(ex), ct);
            }
        }
    }

    /// <summary>Wait for <paramref name="delay"/>, returning early (without throwing) on cancellation.</summary>
    public static async Task PauseAsync(TimeSpan delay, CancellationToken ct)
    {
        // A non-positive value (reachable via post-validation configuration) would throw or spin; floor it.
        if (delay <= TimeSpan.Zero)
        {
            delay = TimeSpan.FromSeconds(1);
        }
        try { await Task.Delay(delay, ct); }
        catch (OperationCanceledException) { }
    }
}
