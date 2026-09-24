namespace StructuredConcurrency;

/// <summary>
/// Default <see cref="ITaskGroup"/> implementation. Create one with <see cref="Open(TaskGroupOptions?, CancellationToken)"/>
/// inside an <c>await using</c> block; the scope closes and all children are awaited when the block exits.
/// </summary>
/// <example>
/// <code>
/// await using var group = TaskGroup.Open(ct: cancellationToken);
/// group.Spawn(ct => FetchAsync(url1, ct));
/// group.Spawn(ct => FetchAsync(url2, ct));
/// // both children are complete (or cancelled) here
/// </code>
/// </example>
public sealed class TaskGroup : ITaskGroup
{
    private readonly TaskGroupOptions _options;
    private readonly CancellationTokenSource _cts;

    private TaskGroup(TaskGroupOptions options, CancellationToken outerToken)
    {
        _options = options;
        _cts = CancellationTokenSource.CreateLinkedTokenSource(outerToken);
    }

    /// <summary>
    /// Opens a new scope.
    /// </summary>
    /// <param name="options">Behavioural options; <see cref="TaskGroupOptions.Default"/> when omitted.</param>
    /// <param name="ct">Outer token; its cancellation cancels the whole group.</param>
    /// <returns>An open task group. Dispose it to close the scope.</returns>
    public static TaskGroup Open(TaskGroupOptions? options = null, CancellationToken ct = default)
        => new(options ?? TaskGroupOptions.Default, ct);

    /// <summary>
    /// Runs <paramref name="body"/> inside a fresh scope and closes the scope afterwards, awaiting all children.
    /// </summary>
    /// <param name="body">Code that spawns children into the provided group.</param>
    /// <param name="options">Behavioural options.</param>
    /// <param name="ct">Outer token.</param>
    public static Task RunAsync(Func<ITaskGroup, Task> body, TaskGroupOptions? options = null, CancellationToken ct = default)
        => throw new NotImplementedException();

    /// <inheritdoc />
    public CancellationToken Token => _cts.Token;

    /// <inheritdoc />
    public int ActiveCount => throw new NotImplementedException();

    /// <inheritdoc />
    public IChildTask Spawn(Func<CancellationToken, Task> work, string? name = null)
        => throw new NotImplementedException();

    /// <inheritdoc />
    public IChildTask<T> Spawn<T>(Func<CancellationToken, Task<T>> work, string? name = null)
        => throw new NotImplementedException();

    /// <inheritdoc />
    public void Cancel() => throw new NotImplementedException();

    /// <inheritdoc />
    public Task WaitAllAsync(CancellationToken cancellationToken = default)
        => throw new NotImplementedException();

    /// <inheritdoc />
    public ValueTask DisposeAsync() => throw new NotImplementedException();
}
