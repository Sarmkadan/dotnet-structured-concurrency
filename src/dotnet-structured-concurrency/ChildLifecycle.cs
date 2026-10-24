namespace StructuredConcurrency;

/// <summary>
/// Per-child cancellation lifecycle shared by <see cref="ChildTask"/> and <see cref="ChildTask{T}"/>:
/// a token linked to the owning group, cancellable on demand, and disposed once the child has finished.
/// </summary>
internal sealed class ChildLifecycle
{
    private readonly CancellationTokenSource _linkedCts;
    private readonly object _gate = new();
    private bool _released;

    /// <summary>
    /// Creates a lifecycle whose token is cancelled when either <paramref name="groupToken"/> or <see cref="Cancel"/> fires.
    /// </summary>
    /// <param name="groupToken">Token of the owning group.</param>
    public ChildLifecycle(CancellationToken groupToken)
    {
        _linkedCts = CancellationTokenSource.CreateLinkedTokenSource(groupToken);
    }

    /// <summary>Token handed to the child's work.</summary>
    public CancellationToken Token => _linkedCts.Token;

    /// <summary>Cancels this child only. A no-op once the child has been released.</summary>
    public void Cancel()
    {
        lock (_gate)
        {
            // Once the child has finished its CTS is disposed; cancelling a finished child is a no-op.
            if (!_released)
            {
                _linkedCts.Cancel();
            }
        }
    }

    /// <summary>Marks the child as finished and disposes its CTS. Called exactly once, when the child's work has completed.</summary>
    public void Release()
    {
        lock (_gate)
        {
            _released = true;
            _linkedCts.Dispose();
        }
    }
}
