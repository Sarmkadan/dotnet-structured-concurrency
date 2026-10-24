namespace StructuredConcurrency;

/// <summary>
/// Opens task groups that all share one set of default <see cref="TaskGroupOptions"/>. Register a single instance in
/// a dependency injection container and inject this interface wherever a scope is needed, instead of passing options
/// around.
/// </summary>
public interface ITaskGroupFactory
{
    /// <summary>
    /// Opens a new scope that runs with the factory's default options.
    /// </summary>
    /// <param name="ct">Outer token; its cancellation cancels the whole group.</param>
    /// <returns>An open task group. Dispose it to close the scope.</returns>
    ITaskGroup Open(CancellationToken ct = default);

    /// <summary>
    /// Runs <paramref name="body"/> inside a fresh scope that runs with the factory's default options, and closes the
    /// scope afterwards. Follows the same rules as <see cref="TaskGroup.RunAsync(Func{ITaskGroup, Task}, TaskGroupOptions?, CancellationToken)"/>.
    /// </summary>
    /// <param name="body">Code that spawns children into the provided group.</param>
    /// <param name="ct">Outer token; its cancellation cancels the whole group.</param>
    /// <returns>A task that completes once the body has finished and every child has been awaited.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="body"/> is <see langword="null"/>. Thrown synchronously, not through the returned task.</exception>
    Task RunAsync(Func<ITaskGroup, Task> body, CancellationToken ct = default);
}
