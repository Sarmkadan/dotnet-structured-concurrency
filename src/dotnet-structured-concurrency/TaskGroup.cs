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

    // _children, _failures and the _disposed check share _gate, so a child that finishes
    // before Spawn returns cannot remove itself before it has been added.
    private readonly object _gate = new();
    private readonly HashSet<IChildTask> _children = new();
    private readonly List<ChildFailure> _failures = new();
    private volatile bool _disposed;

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
    public int ActiveCount
    {
        get
        {
            lock (_gate)
            {
                // Removal in OnChildCompleted runs on a continuation, so a finished child may still be in
                // _children for a moment; IsCompleted makes the count exact as soon as a child finishes.
                var active = 0;
                foreach (var child in _children)
                {
                    if (!child.IsCompleted)
                    {
                        active++;
                    }
                }

                return active;
            }
        }
    }

    /// <inheritdoc />
    public IChildTask Spawn(Func<CancellationToken, Task> work, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(work);

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            return Register(new ChildTask(name, _cts.Token, work));
        }
    }

    /// <inheritdoc />
    public IChildTask<T> Spawn<T>(Func<CancellationToken, Task<T>> work, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(work);

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            return Register(new ChildTask<T>(name, _cts.Token, work));
        }
    }

    /// <inheritdoc />
    public void Cancel()
    {
        try
        {
            // Cancelling the CTS fires the callbacks of every linked child token. Not under _gate: child
            // completion takes _gate, and the cancel must not wait on it.
            _cts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The scope has already been closed; there is nothing left to cancel.
        }
    }

    /// <inheritdoc />
    public async Task WaitAllAsync(CancellationToken cancellationToken = default)
    {
        Task[] snapshot;
        lock (_gate)
        {
            // Children spawned after this point are deliberately not awaited.
            snapshot = _children.Select(child => child.Completion).ToArray();
        }

        // Faults are reported at DisposeAsync, so each child is observed here without propagating its exception.
        var observed = snapshot.Select(Observe);

        // Only the wait is bounded by cancellationToken; the children keep running.
        await Task.WhenAll(observed).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    /// <remarks>
    /// Closes the scope. Spawning stops, every child is awaited, and the group's cancellation source is released.
    /// Child exceptions are not rethrown directly; they are collected and thrown together as a
    /// <see cref="TaskGroupException"/>. Calling this again is a no-op.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            // Set under _gate so that no Spawn can add a child after the snapshot below.
            _disposed = true;
        }

        // Hooks for TaskGroupOptions.Timeout (cancel _cts once the deadline passes) and
        // TaskGroupOptions.ShutdownGracePeriod (bound the wait below and stop waiting on children that ignore
        // their token). Neither is implemented yet; the wait is unbounded.

        // A child's failure is recorded in OnChildCompleted, which runs as a continuation and can lag behind
        // its Completion task. Looping until _children is empty guarantees every failure has been recorded.
        while (true)
        {
            Task[] pending;
            lock (_gate)
            {
                if (_children.Count == 0)
                {
                    break;
                }

                pending = _children.Select(child => child.Completion).ToArray();
            }

            await Task.WhenAll(pending.Select(Observe)).ConfigureAwait(false);

            // Awaiting completed tasks does not yield, so give the removal continuations a turn to run.
            await Task.Yield();
        }

        ChildFailure[] failures;
        lock (_gate)
        {
            failures = _failures.ToArray();
        }

        _cts.Dispose();

        if (failures.Length > 0)
        {
            throw new TaskGroupException(failures);
        }
    }

    /// <summary>
    /// Returns a task that completes when <paramref name="completion"/> does, whatever its outcome, so the
    /// child's exception is not rethrown by the caller.
    /// </summary>
    private static Task Observe(Task completion) => completion.ContinueWith(
        _ => { },
        CancellationToken.None,
        TaskContinuationOptions.None,
        TaskScheduler.Default);

    /// <summary>
    /// Adds a freshly created child to the scope and hooks its completion. Must be called with <c>_gate</c> held,
    /// after the disposed check, so the child is in <c>_children</c> before it can finish.
    /// </summary>
    private TChild Register<TChild>(TChild child) where TChild : IChildTask
    {
        _children.Add(child);

        child.Completion.ContinueWith(
            t => OnChildCompleted(child, t),
            CancellationToken.None,
            TaskContinuationOptions.None,
            TaskScheduler.Default);

        return child;
    }

    private void OnChildCompleted(IChildTask child, Task completion)
    {
        lock (_gate)
        {
            _children.Remove(child);

            if (completion.IsFaulted)
            {
                _failures.Add(new ChildFailure(child.Name, completion.Exception!.InnerException ?? completion.Exception));
            }
        }
    }
}
