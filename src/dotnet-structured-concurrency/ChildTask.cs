namespace StructuredConcurrency;

/// <summary>
/// Owns a single spawned child: its work, its per-child cancellation and its completion task.
/// </summary>
internal sealed class ChildTask : IChildTask
{
    private readonly CancellationTokenSource _linkedCts;
    private readonly object _gate = new();
    private bool _disposed;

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
        _linkedCts = CancellationTokenSource.CreateLinkedTokenSource(groupToken);
        Completion = RunAsync(work, _linkedCts.Token);
    }

    /// <inheritdoc />
    public string? Name { get; }

    /// <inheritdoc />
    public Task Completion { get; }

    /// <inheritdoc />
    public bool IsCompleted => Completion.IsCompleted;

    /// <inheritdoc />
    public void Cancel()
    {
        lock (_gate)
        {
            // Once the child has finished its CTS is disposed; cancelling a finished child is a no-op.
            if (!_disposed)
            {
                _linkedCts.Cancel();
            }
        }
    }

    private async Task RunAsync(Func<CancellationToken, Task> work, CancellationToken token)
    {
        try
        {
            await Task.Run(() => work(token), token).ConfigureAwait(false);
        }
        finally
        {
            lock (_gate)
            {
                _disposed = true;
                _linkedCts.Dispose();
            }
        }
    }
}
