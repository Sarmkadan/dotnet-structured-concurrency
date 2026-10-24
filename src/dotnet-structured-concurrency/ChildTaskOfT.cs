namespace StructuredConcurrency;

/// <summary>
/// Owns a single value-producing child: its work, its per-child cancellation and its result task.
/// </summary>
/// <typeparam name="T">Type of the produced value.</typeparam>
internal sealed class ChildTask<T> : IChildTask<T>
{
    private readonly ChildLifecycle _lifecycle;

    /// <summary>
    /// Starts <paramref name="work"/> on the thread pool.
    /// </summary>
    /// <param name="name">Diagnostic name, or <see langword="null"/>.</param>
    /// <param name="groupToken">Token of the owning group; cancelling it cancels this child.</param>
    /// <param name="work">The child's work, given the linked token.</param>
    public ChildTask(string? name, CancellationToken groupToken, Func<CancellationToken, Task<T>> work)
    {
        ArgumentNullException.ThrowIfNull(work);

        Name = name;
        _lifecycle = new ChildLifecycle(groupToken);
        Result = RunAsync(work);
    }

    /// <inheritdoc />
    public string? Name { get; }

    /// <inheritdoc />
    public Task<T> Result { get; }

    /// <inheritdoc />
    public Task Completion => Result;

    /// <inheritdoc />
    public bool IsCompleted => Result.IsCompleted;

    /// <summary>The lifecycle that owns this child's token and cancellation record.</summary>
    internal ChildLifecycle Lifecycle => _lifecycle;

    /// <inheritdoc />
    public void Cancel() => _lifecycle.Cancel();

    private async Task<T> RunAsync(Func<CancellationToken, Task<T>> work)
    {
        try
        {
            return await Task.Run(() => work(_lifecycle.Token), _lifecycle.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException canceled)
        {
            _lifecycle.RecordCancellation(canceled);
            throw;
        }
        finally
        {
            _lifecycle.Release();
        }
    }
}
