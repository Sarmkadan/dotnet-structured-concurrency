namespace StructuredConcurrency;

/// <summary>
/// Owns a single spawned child: its work, its per-child cancellation and its completion task.
/// </summary>
internal sealed class ChildTask : IChildTask
{
    private readonly ChildLifecycle _lifecycle;

    /// <summary>
    /// Starts <paramref name="work"/> on the thread pool.
    /// </summary>
    /// <param name="name">Diagnostic name, or <see langword="null"/>.</param>
    /// <param name="groupToken">Token of the owning group; cancelling it cancels this child.</param>
    /// <param name="work">The child's work, given the linked token.</param>
    public ChildTask(string? name, CancellationToken groupToken, Func<CancellationToken, Task> work)
    {
        ArgumentNullException.ThrowIfNull(work);

        Name = name;
        _lifecycle = new ChildLifecycle(groupToken);
        Completion = RunAsync(work);
    }

    /// <inheritdoc />
    public string? Name { get; }

    /// <inheritdoc />
    public Task Completion { get; }

    /// <inheritdoc />
    public bool IsCompleted => Completion.IsCompleted;

    /// <summary>The lifecycle that owns this child's token and cancellation record.</summary>
    internal ChildLifecycle Lifecycle => _lifecycle;

    /// <inheritdoc />
    public void Cancel() => _lifecycle.Cancel();

    private async Task RunAsync(Func<CancellationToken, Task> work)
    {
        try
        {
            await Task.Run(() => work(_lifecycle.Token), _lifecycle.Token).ConfigureAwait(false);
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
