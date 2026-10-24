namespace StructuredConcurrency;

/// <summary>
/// Raised at scope exit when one or more children of an <see cref="ITaskGroup"/> faulted.
/// </summary>
public sealed class TaskGroupException : AggregateException
{
    /// <summary>
    /// Creates an exception describing the failed children.
    /// </summary>
    /// <remarks>
    /// The failures are copied into an internal array, so later changes to the source list
    /// do not affect this exception.
    /// </remarks>
    /// <param name="failures">Faulting children paired with their exceptions. Must be non-empty and contain no null entries or null exceptions.</param>
    /// <exception cref="ArgumentNullException"><paramref name="failures"/> is null.</exception>
    /// <exception cref="ArgumentException"><paramref name="failures"/> is empty, or contains a null element or a <see cref="ChildFailure"/> with a null exception.</exception>
    public TaskGroupException(IReadOnlyList<ChildFailure> failures)
        : this(Validate(failures))
    {
    }

    private TaskGroupException(ChildFailure[] failures)
        : base("One or more child tasks in the task group faulted.", failures.Select(f => f.Exception))
    {
        Failures = failures;
    }

    /// <summary>Per-child failure details, in the order the failures were observed. The list is a snapshot taken at construction.</summary>
    public IReadOnlyList<ChildFailure> Failures { get; }

    private static ChildFailure[] Validate(IReadOnlyList<ChildFailure> failures)
    {
        ArgumentNullException.ThrowIfNull(failures);

        if (failures.Count == 0)
        {
            throw new ArgumentException("At least one child failure is required.", nameof(failures));
        }

        var copy = failures.ToArray();
        foreach (var failure in copy)
        {
            if (failure is null)
            {
                throw new ArgumentException("Failures must not contain null elements.", nameof(failures));
            }

            if (failure.Exception is null)
            {
                throw new ArgumentException("Every child failure must carry a non-null exception.", nameof(failures));
            }
        }

        return copy;
    }
}

/// <summary>
/// A single child failure captured by the group.
/// </summary>
/// <param name="Name">Diagnostic name of the child, if any.</param>
/// <param name="Exception">The exception that faulted the child.</param>
public sealed record ChildFailure(string? Name, Exception Exception)
{
    /// <summary>The exception that faulted the child. Never null.</summary>
    public Exception Exception { get; init; } = RequireException(Exception);

    private static Exception RequireException(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return exception;
    }
}
