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
        // Read once here: the source is disposed on release, and the token is still needed to classify the child's outcome.
        Token = _linkedCts.Token;
    }

    /// <summary>Token handed to the child's work.</summary>
    public CancellationToken Token { get; }

    /// <summary>
    /// The <see cref="OperationCanceledException"/> the child's work threw, if it finished by cancellation. A cancelled
    /// task does not keep its exception, so the group reads it from here to tell the child's own cancellation from a foreign one.
    /// </summary>
    public OperationCanceledException? Cancellation { get; private set; }

    /// <summary>Keeps the cancellation the child's work threw. Called by the child before its task is completed.</summary>
    /// <param name="cancellation">The exception thrown by the child's work.</param>
    public void RecordCancellation(OperationCanceledException cancellation) => Cancellation = cancellation;

    /// <summary>Cancels this child only. A no-op once the child has been released.</summary>
    public void Cancel()
    {
        lock (_gate)
        {
            // Once the child has finished its CTS is disposed; cancelling a finished child is a no-op.
            if (_released)
            {
                return;
            }
        }

        // Outside the lock: Cancel runs registered callbacks synchronously, and those may block on the child finishing,
        // which needs Release to take the same lock.
        try
        {
            _linkedCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // Release disposed the CTS between the check and the cancel, so the child has already finished.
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
