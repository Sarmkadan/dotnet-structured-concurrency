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
    /// <param name="failures">Faulting children paired with their exceptions.</param>
    public TaskGroupException(IReadOnlyList<ChildFailure> failures)
        : this(failures.ToArray())
    {
    }

    private TaskGroupException(ChildFailure[] failures)
        : base("One or more child tasks in the task group faulted.", failures.Select(f => f.Exception))
    {
        Failures = failures;
    }

    /// <summary>Per-child failure details, in the order the failures were observed. The list is a snapshot taken at construction.</summary>
    public IReadOnlyList<ChildFailure> Failures { get; }
}

/// <summary>
/// A single child failure captured by the group.
/// </summary>
/// <param name="Name">Diagnostic name of the child, if any.</param>
/// <param name="Exception">The exception that faulted the child.</param>
public sealed record ChildFailure(string? Name, Exception Exception);
