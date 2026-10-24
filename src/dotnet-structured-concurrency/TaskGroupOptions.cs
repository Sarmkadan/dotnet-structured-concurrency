namespace StructuredConcurrency;

/// <summary>
/// Controls how an <see cref="ITaskGroup"/> reacts to child failures and how many children may run at once.
/// </summary>
public sealed class TaskGroupOptions
{
    /// <summary>Default options: fail-fast, unbounded concurrency, no timeout.</summary>
    public static TaskGroupOptions Default { get; } = new();

    /// <summary>What happens when a child faults. Default is <see cref="FailurePolicy.CancelSiblings"/>.</summary>
    public FailurePolicy FailurePolicy { get; init; } = FailurePolicy.CancelSiblings;

    /// <summary>
    /// Maximum number of children executing simultaneously. <see langword="null"/> means unbounded.
    /// Excess children are queued and started as slots free up.
    /// </summary>
    public int? MaxConcurrency { get; init; }

    /// <summary>
    /// Overall deadline for the scope. When exceeded, the group is cancelled and disposal throws
    /// <see cref="TimeoutException"/> wrapped in <see cref="TaskGroupException"/>.
    /// </summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>
    /// Grace period after cancellation before disposal stops waiting for children that ignore their token. Each such
    /// child is reported as a <see cref="TimeoutException"/> in <see cref="TaskGroupException"/>.
    /// <see langword="null"/> means wait indefinitely (strictly structured).
    /// </summary>
    public TimeSpan? ShutdownGracePeriod { get; init; }

    /// <summary>
    /// Whether <see cref="OperationCanceledException"/> raised by children in response to the group's own
    /// cancellation is swallowed rather than reported. Default <see langword="true"/>.
    /// </summary>
    public bool IgnoreOwnCancellation { get; init; } = true;
}

/// <summary>
/// Strategy applied when a child of a task group faults.
/// </summary>
public enum FailurePolicy
{
    /// <summary>Cancel all siblings immediately and rethrow the first failure at scope exit.</summary>
    CancelSiblings,

    /// <summary>Let siblings run to completion; aggregate all failures at scope exit.</summary>
    CollectAll,
}
