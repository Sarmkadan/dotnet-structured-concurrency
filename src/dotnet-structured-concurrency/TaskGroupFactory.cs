namespace StructuredConcurrency;

/// <summary>
/// Default <see cref="ITaskGroupFactory"/> implementation. Holds one preconfigured <see cref="TaskGroupOptions"/> and
/// applies it to every group it opens.
/// </summary>
/// <example>
/// <code>
/// services.AddSingleton&lt;ITaskGroupFactory&gt;(new TaskGroupFactory(new TaskGroupOptions { MaxConcurrency = 8 }));
/// </code>
/// </example>
public sealed class TaskGroupFactory : ITaskGroupFactory
{
    private readonly TaskGroupOptions _defaults;

    /// <summary>
    /// Creates a factory that opens every group with <paramref name="defaults"/>.
    /// </summary>
    /// <param name="defaults">Options applied to every group this factory opens.</param>
    /// <exception cref="ArgumentNullException"><paramref name="defaults"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="defaults"/> has an out-of-range concurrency limit, timeout or grace period.</exception>
    /// <exception cref="ArgumentException"><paramref name="defaults"/> has an undefined <see cref="FailurePolicy"/>.</exception>
    public TaskGroupFactory(TaskGroupOptions defaults)
    {
        ArgumentNullException.ThrowIfNull(defaults);

        // Validated here so a bad configuration fails at registration rather than on the first Open.
        _defaults = defaults.Validate();
    }

    /// <inheritdoc />
    public ITaskGroup Open(CancellationToken ct = default) => TaskGroup.Open(_defaults, ct);

    /// <inheritdoc />
    public Task RunAsync(Func<ITaskGroup, Task> body, CancellationToken ct = default) => TaskGroup.RunAsync(body, _defaults, ct);
}
