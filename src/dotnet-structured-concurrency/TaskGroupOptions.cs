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

    // Longest delay the timer APIs accept (uint.MaxValue - 1 ms, about 49.7 days).
    private static readonly TimeSpan _maxDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>
    /// Checks that the options can be used and returns the options the group should run with.
    /// </summary>
    /// <remarks>
    /// <see cref="Timeout"/> set to <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> means "no deadline", which is
    /// the same as <see langword="null"/>. It is accepted and normalised: the returned copy has <see cref="Timeout"/> set
    /// to <see langword="null"/>. Every other non-positive timeout is rejected. When nothing needs normalising, this
    /// instance is returned as is, so the call can be chained.
    /// </remarks>
    /// <returns>This instance, or a copy with an infinite timeout normalised to <see langword="null"/>.</returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="MaxConcurrency"/> is less than 1, <see cref="Timeout"/> is zero or negative (other than
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>), <see cref="ShutdownGracePeriod"/> is negative, or either
    /// time span exceeds <c>uint.MaxValue - 1</c> milliseconds (about 49.7 days).
    /// </exception>
    /// <exception cref="ArgumentException"><see cref="FailurePolicy"/> is not a defined <see cref="FailurePolicy"/> value.</exception>
    public TaskGroupOptions Validate()
    {
        if (MaxConcurrency is { } maxConcurrency && maxConcurrency < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxConcurrency),
                maxConcurrency,
                "MaxConcurrency must be at least 1 when set. Use null for unbounded concurrency.");
        }

        if (!Enum.IsDefined(FailurePolicy))
        {
            throw new ArgumentException("FailurePolicy must be a defined FailurePolicy value.", nameof(FailurePolicy));
        }

        if (ShutdownGracePeriod is { } gracePeriod && gracePeriod < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ShutdownGracePeriod),
                gracePeriod,
                "ShutdownGracePeriod must not be negative. Use null to wait indefinitely.");
        }

        if (ShutdownGracePeriod is { } longGracePeriod && longGracePeriod > _maxDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ShutdownGracePeriod),
                longGracePeriod,
                "ShutdownGracePeriod must not exceed about 49.7 days (uint.MaxValue - 1 milliseconds). Use null to wait indefinitely.");
        }

        // Timeout is shadowed by this property, so the framework constant is spelled out in full.
        if (Timeout == System.Threading.Timeout.InfiniteTimeSpan)
        {
            // Init-only properties can only be set in an object initializer, so the copy lists every property.
            return new TaskGroupOptions
            {
                FailurePolicy = FailurePolicy,
                MaxConcurrency = MaxConcurrency,
                Timeout = null,
                ShutdownGracePeriod = ShutdownGracePeriod,
                IgnoreOwnCancellation = IgnoreOwnCancellation,
            };
        }

        if (Timeout is { } timeout && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(Timeout),
                timeout,
                "Timeout must be positive when set. Use null or Timeout.InfiniteTimeSpan for no deadline.");
        }

        if (Timeout is { } longTimeout && longTimeout > _maxDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(Timeout),
                longTimeout,
                "Timeout must not exceed about 49.7 days (uint.MaxValue - 1 milliseconds). Use null or Timeout.InfiniteTimeSpan for no deadline.");
        }

        return this;
    }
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
