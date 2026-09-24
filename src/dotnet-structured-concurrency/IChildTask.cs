namespace StructuredConcurrency;

/// <summary>
/// Handle to a single child spawned inside an <see cref="ITaskGroup"/>.
/// </summary>
public interface IChildTask
{
    /// <summary>Diagnostic name supplied at spawn time, or <see langword="null"/>.</summary>
    string? Name { get; }

    /// <summary>The underlying task. Faults are also reported to the owning group.</summary>
    Task Completion { get; }

    /// <summary><see langword="true"/> once the child has completed in any state.</summary>
    bool IsCompleted { get; }

    /// <summary>Cancels this child only; siblings are unaffected.</summary>
    void Cancel();
}

/// <summary>
/// Handle to a value-producing child spawned inside an <see cref="ITaskGroup"/>.
/// </summary>
/// <typeparam name="T">Type of the produced value.</typeparam>
public interface IChildTask<T> : IChildTask
{
    /// <summary>The underlying task carrying the child's result.</summary>
    Task<T> Result { get; }
}
