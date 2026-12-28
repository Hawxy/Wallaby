using Wallaby.Internal;

namespace Wallaby.Tests.Unit;

public class RetryLoopTests
{
    [Test]
    public async Task Passes_repeat_until_one_is_done()
    {
        var passes = 0;

        await RetryLoop.RunAsync(
            _ => Task.FromResult(++passes == 3 ? LoopStep.Done : LoopStep.Continue),
            _ => throw new InvalidOperationException("no pass failed"),
            CancellationToken.None);

        passes.ShouldBe(3);
    }

    [Test]
    public async Task A_failed_pass_is_reported_and_retried()
    {
        var passes = 0;
        var failures = new List<string>();

        await RetryLoop.RunAsync(
            _ => ++passes < 3 ? throw new InvalidOperationException($"pass {passes}") : Task.FromResult(LoopStep.Done),
            ex =>
            {
                failures.Add(ex.Message);
                return TimeSpan.FromMilliseconds(1);
            },
            CancellationToken.None);

        failures.ShouldBe(["pass 1", "pass 2"]);
        passes.ShouldBe(3);
    }

    [Test]
    public async Task Cancellation_during_a_pass_ends_the_loop_without_reporting_a_failure()
    {
        using var stop = new CancellationTokenSource();
        var failures = 0;

        await RetryLoop.RunAsync(
            async ct =>
            {
                await stop.CancelAsync();
                await Task.Delay(Timeout.Infinite, ct);
                return LoopStep.Continue;
            },
            _ =>
            {
                failures++;
                return TimeSpan.FromMilliseconds(1);
            },
            stop.Token);

        failures.ShouldBe(0);
    }

    [Test]
    public async Task A_cancellation_from_another_source_is_a_failure()
    {
        var passes = 0;
        var failures = new List<Exception>();

        await RetryLoop.RunAsync(
            _ => ++passes == 1 ? throw new TaskCanceledException("timed out") : Task.FromResult(LoopStep.Done),
            ex =>
            {
                failures.Add(ex);
                return TimeSpan.FromMilliseconds(1);
            },
            CancellationToken.None);

        failures.ShouldHaveSingleItem().ShouldBeOfType<TaskCanceledException>();
    }

    [Test]
    public async Task Cancellation_during_the_pause_ends_the_loop()
    {
        using var stop = new CancellationTokenSource();
        var passes = 0;

        await RetryLoop.RunAsync(
            _ =>
            {
                passes++;
                throw new InvalidOperationException("boom");
            },
            _ =>
            {
                stop.CancelAfter(TimeSpan.FromMilliseconds(20));
                return TimeSpan.FromMinutes(5);
            },
            stop.Token).WaitAsync(TimeSpan.FromSeconds(30));

        passes.ShouldBe(1);
    }

    [Test]
    public async Task A_non_positive_pause_still_waits()
    {
        using var stop = new CancellationTokenSource();

        var pause = RetryLoop.PauseAsync(TimeSpan.Zero, stop.Token);

        pause.IsCompleted.ShouldBeFalse();
        await stop.CancelAsync();
        await pause;
    }
}
