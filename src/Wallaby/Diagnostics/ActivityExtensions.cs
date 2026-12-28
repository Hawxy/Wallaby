using System.Diagnostics;

namespace Wallaby.Diagnostics;

internal static class ActivityExtensions
{
    /// <summary>Mark the span failed and attach the exception; a no-op when the span isn't sampled.</summary>
    internal static void Fail(this Activity? activity, Exception ex)
    {
        activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
        activity?.AddException(ex);
    }
}
