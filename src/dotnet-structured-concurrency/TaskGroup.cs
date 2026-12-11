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
    private readonly CancellationToken _outerToken;
    private readonly CancellationTokenSource _cts;

    // Captured at construction: CancellationTokenSource.Token throws once _cts is disposed, and the token is still needed after that.
    private readonly CancellationToken _token;

    // Null when no timeout is configured. Armed at construction; cancelling it cancels _cts through the link.
    private readonly CancellationTokenSource? _deadline;

    // Null when concurrency is unbounded. Children acquire a slot before running their work and release it when it ends.
    private readonly SemaphoreSlim? _throttle;

    private const string NullTaskMessage =
        "The child's work delegate returned null instead of a Task. Return a Task (for example Task.CompletedTask) from the work delegate.";

    // _children, _failures, _timedOut and _state share _gate, so a child that finishes
    // before Spawn returns cannot remove itself before it has been added.
    private readonly object _gate = new();
    private readonly HashSet<IChildTask> _children = new();
    private readonly List<ChildFailure> _failures = new();
    private GroupState _state = GroupState.Open;

    // Open: children may be spawned. Closing: DisposeAsync has started and children may still spawn until the
    // drain sees none left. Closed: the final empty check passed under _gate, so nothing can be added any more.
    private enum GroupState
    {
        Open,
        Closing,
        Closed,
    }

    // Set when the deadline fires while the outer token is still live, so an outer cancellation is never a timeout.
    private volatile bool _timedOut;

    private TaskGroup(TaskGroupOptions options, CancellationToken outerToken)
    {
        _options = options;
        _outerToken = outerToken;
        _throttle = options.MaxConcurrency is int max ? new SemaphoreSlim(max, max) : null;

        if (options.Timeout is { } timeout)
        {
            _deadline = new CancellationTokenSource(timeout);
            _cts = CancellationTokenSource.CreateLinkedTokenSource(outerToken, _deadline.Token);
            _deadline.Token.Register(OnDeadline);
        }
        else
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(outerToken);
        }

        _token = _cts.Token;
    }

    /// <summary>
    /// Opens a new scope.
    /// </summary>
    /// <param name="options">Behavioural options; <see cref="TaskGroupOptions.Default"/> when omitted.</param>
    /// <param name="ct">Outer token; its cancellation cancels the whole group.</param>
    /// <returns>An open task group. Dispose it to close the scope.</returns>
    /// <remarks>
    /// <paramref name="options"/> is checked with <see cref="TaskGroupOptions.Validate"/> before anything is allocated, so
    /// invalid options fail here rather than later.
    /// <paramref name="ct"/> is linked into the group's token with <see cref="CancellationTokenSource.CreateLinkedTokenSource(CancellationToken, CancellationToken)"/>,
    /// so a token whose source has already been disposed is not checked here: the group is opened without an error and
    /// that token's cancellation never reaches it. Pass a token from a live source.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> has an out-of-range concurrency limit, timeout or grace period.</exception>
    /// <exception cref="ArgumentException"><paramref name="options"/> has an undefined <see cref="FailurePolicy"/>.</exception>
    public static TaskGroup Open(TaskGroupOptions? options = null, CancellationToken ct = default)
        => new((options ?? TaskGroupOptions.Default).Validate(), ct);

    /// <summary>
    /// Runs <paramref name="body"/> inside a fresh scope and closes the scope afterwards, awaiting all children.
    /// </summary>
    /// <remarks>
    /// Equivalent to <c>await using var group = Open(options, ct); await body(group);</c>, except that a throwing
    /// <paramref name="body"/> cancels the group before the scope closes, so siblings stop instead of running on.
    /// When the scope closes, the outcome follows these rules:
    /// <list type="bullet">
    /// <item>Body completes and no child faults: returns normally.</item>
    /// <item>Body completes and a child faults: throws <see cref="TaskGroupException"/>.</item>
    /// <item>Body throws and no child faults: the body's exception is rethrown unchanged, type and stack trace kept.</item>
    /// <item>Body throws and a child faults: throws an <see cref="AggregateException"/> whose inner exceptions are, in
    /// order, the body's exception and the <see cref="TaskGroupException"/>. The body's exception is never swallowed.</item>
    /// </list>
    /// </remarks>
    /// <param name="body">Code that spawns children into the provided group.</param>
    /// <param name="options">Behavioural options; <see cref="TaskGroupOptions.Default"/> when omitted.</param>
    /// <param name="ct">Outer token; its cancellation cancels the whole group.</param>
    /// <returns>A task that completes once the body has finished and every child has been awaited.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="body"/> is <see langword="null"/>. Thrown synchronously, not through the returned task.</exception>
    /// <exception cref="TaskGroupException">Thrown through the returned task when a child faulted and the body completed normally.</exception>
    public static Task RunAsync(Func<ITaskGroup, Task> body, TaskGroupOptions? options = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);

        return RunScopeAsync(body, options, ct);
    }

    private static async Task RunScopeAsync(Func<ITaskGroup, Task> body, TaskGroupOptions? options, CancellationToken ct)
    {
        var group = Open(options, ct);
        try
        {
            await body(group).ConfigureAwait(false);
        }
        catch (Exception bodyException)
        {
            // Stop the siblings first; otherwise the scope would wait for children that have no reason to stop.
            group.Cancel();

            try
            {
                await group.DisposeAsync().ConfigureAwait(false);
            }
            catch (TaskGroupException groupException)
            {
                throw new AggregateException(
                    "The task group body and one or more children faulted.",
                    bodyException,
                    groupException);
            }

            // Only the body faulted: this rethrows the body's exception unchanged.
            throw;
        }

        await group.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Runs <paramref name="body"/> inside a fresh scope that produces a value, closes the scope afterwards, and
    /// returns the value. Follows the same rules as <see cref="RunAsync(Func{ITaskGroup, Task}, TaskGroupOptions?, CancellationToken)"/>.
    /// </summary>
    /// <typeparam name="T">Type of the value returned by <paramref name="body"/>.</typeparam>
    /// <param name="body">Code that spawns children into the provided group and returns a value.</param>
    /// <param name="options">Behavioural options; <see cref="TaskGroupOptions.Default"/> when omitted.</param>
    /// <param name="ct">Outer token; its cancellation cancels the whole group.</param>
    /// <returns>The value returned by <paramref name="body"/>, available once every child has been awaited.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="body"/> is <see langword="null"/>. Thrown synchronously, not through the returned task.</exception>
    public static Task<T> RunAsync<T>(Func<ITaskGroup, Task<T>> body, TaskGroupOptions? options = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(body);

        return RunScopeAsync(body, options, ct);
    }

    private static async Task<T> RunScopeAsync<T>(Func<ITaskGroup, Task<T>> body, TaskGroupOptions? options, CancellationToken ct)
    {
        T? result = default;
        // Block body without a return value, so overload resolution picks the Task overload rather than recursing into this one.
        await RunAsync(async group => { result = await body(group).ConfigureAwait(false); }, options, ct).ConfigureAwait(false);
        return result!;
    }

    /// <inheritdoc />
    public CancellationToken Token => _token;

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

    /// <summary>
    /// Starts a child operation inside the scope. The child receives <see cref="Token"/> and must observe it.
    /// </summary>
    /// <remarks>
    /// If <paramref name="work"/> returns <see langword="null"/> instead of a task, the child completes as a failure
    /// with an <see cref="InvalidOperationException"/>, which is reported like any other child fault.
    /// </remarks>
    /// <param name="work">The asynchronous body of the child.</param>
    /// <param name="name">Optional diagnostic name, surfaced in <see cref="TaskGroupException"/>.</param>
    /// <returns>A handle that can be awaited or cancelled individually.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="work"/> is <see langword="null"/>. No child is registered.</exception>
    /// <exception cref="ObjectDisposedException">The scope has fully closed and no child can be added.</exception>
    public IChildTask Spawn(Func<CancellationToken, Task> work, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(work);

        lock (_gate)
        {
            ThrowIfDisposed();

            var child = new ChildTask(name, _cts.Token, Throttle(RejectNullTask(work)));
            return Register(child, child.Lifecycle);
        }
    }

    /// <summary>
    /// Starts a child operation that produces a value.
    /// </summary>
    /// <remarks>
    /// If <paramref name="work"/> returns <see langword="null"/> instead of a task, the child completes as a failure
    /// with an <see cref="InvalidOperationException"/>, which is reported like any other child fault.
    /// </remarks>
    /// <typeparam name="T">Type of the produced value.</typeparam>
    /// <param name="work">The asynchronous body of the child.</param>
    /// <param name="name">Optional diagnostic name.</param>
    /// <returns>A handle whose <see cref="IChildTask{T}.Result"/> completes with the child's value.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="work"/> is <see langword="null"/>. No child is registered.</exception>
    /// <exception cref="ObjectDisposedException">The scope has fully closed and no child can be added.</exception>
    public IChildTask<T> Spawn<T>(Func<CancellationToken, Task<T>> work, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(work);

        lock (_gate)
        {
            ThrowIfDisposed();

            var child = new ChildTask<T>(name, _cts.Token, Throttle(RejectNullTask(work)));
            return Register(child, child.Lifecycle);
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
    /// <exception cref="ObjectDisposedException">Disposal has begun. Thrown through the returned task.</exception>
    public async Task WaitAllAsync(CancellationToken cancellationToken = default)
    {
        Task[] snapshot;
        lock (_gate)
        {
            if (_state != GroupState.Open)
            {
                throw new ObjectDisposedException(nameof(TaskGroup));
            }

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
    /// Closes the scope. Every child is awaited, and the group's cancellation source is released. Children that are
    /// still running may spawn more children while the scope drains, and those are awaited too; once the last child
    /// has finished, spawning throws. Child exceptions are not rethrown directly; they are collected and thrown together as a
    /// <see cref="TaskGroupException"/>. Calling this again is a no-op.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_state != GroupState.Open)
            {
                return;
            }

            // Set under _gate so that the transition is ordered against Spawn and WaitAllAsync.
            _state = GroupState.Closing;
        }

        var abandonedAny = await AwaitChildrenAsync().ConfigureAwait(false);

        ChildFailure[] failures;
        lock (_gate)
        {
            // The deadline is reported as a failure of the scope itself, so it has no child name.
            if (_timedOut)
            {
                _failures.Add(new ChildFailure(null, new TimeoutException($"Task group exceeded its timeout of {_options.Timeout}.")));
            }

            failures = _failures.ToArray();
        }

        // An abandoned child may still call Release on the throttle later, so the throttle is only disposed
        // when every child has finished.
        if (!abandonedAny)
        {
            _throttle?.Dispose();
        }

        _deadline?.Dispose();
        _cts.Dispose();

        if (failures.Length > 0)
        {
            throw new TaskGroupException(failures);
        }
    }

    /// <summary>
    /// Waits until every child has finished and its failure, if any, is recorded. While the group token is not
    /// cancelled the wait is unbounded. With <see cref="TaskGroupOptions.ShutdownGracePeriod"/>, once the token is
    /// cancelled the wait ends after that period, and each child still running is removed from the scope and
    /// recorded as a <see cref="TimeoutException"/>.
    /// </summary>
    /// <returns><see langword="true"/> when at least one child was abandoned.</returns>
    private async Task<bool> AwaitChildrenAsync()
    {
        var abandonedAny = false;

        // Completes when the group is cancelled. The registration is disposed when the wait ends.
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = _cts.Token.Register(() => cancelled.TrySetResult());

        // Completes once the group is cancelled and the grace period has passed; null when no grace period is set.
        var graceElapsed = _options.ShutdownGracePeriod is { } grace ? GraceElapsedAsync(cancelled.Task, grace) : null;

        // A child's failure is recorded in OnChildCompleted, which runs as a continuation and can lag behind
        // its Completion task. Looping until _children is empty guarantees every failure has been recorded.
        while (true)
        {
            Task[] pending;
            lock (_gate)
            {
                if (_children.Count == 0)
                {
                    // Closed in the same lock as the empty check, so no child can be added after it.
                    _state = GroupState.Closed;
                    return abandonedAny;
                }

                pending = _children.Select(child => child.Completion).ToArray();
            }

            var all = Task.WhenAll(pending.Select(Observe));
            if (graceElapsed is null)
            {
                await all.ConfigureAwait(false);
            }
            else if (await Task.WhenAny(all, graceElapsed).ConfigureAwait(false) == graceElapsed && !all.IsCompleted)
            {
                abandonedAny |= AbandonRunningChildren() > 0;
            }

            // Awaiting completed tasks does not yield, so give the removal continuations a turn to run.
            await Task.Yield();
        }
    }

    /// <summary>
    /// Stops waiting for children that are still running: removes them from the scope and records a
    /// <see cref="TimeoutException"/> for each. Their work is not stopped; a late failure is no longer reported.
    /// </summary>
    /// <returns>The number of children abandoned.</returns>
    private int AbandonRunningChildren()
    {
        lock (_gate)
        {
            var running = _children.Where(child => !child.IsCompleted).ToList();
            foreach (var child in running)
            {
                _children.Remove(child);
                _failures.Add(new ChildFailure(
                    child.Name,
                    new TimeoutException("Child ignored cancellation within the shutdown grace period.")));
            }

            return running.Count;
        }
    }

    /// <summary>
    /// Completes <paramref name="grace"/> after <paramref name="cancelled"/> completes.
    /// </summary>
    private static async Task GraceElapsedAsync(Task cancelled, TimeSpan grace)
    {
        await cancelled.ConfigureAwait(false);
        await Task.Delay(grace).ConfigureAwait(false);
    }

    /// <summary>
    /// Wraps a child's work so it waits for a concurrency slot before running. A child cancelled while queued
    /// throws from the wait without acquiring a slot. Returns <paramref name="work"/> unchanged when unbounded.
    /// </summary>
    private Func<CancellationToken, Task> Throttle(Func<CancellationToken, Task> work)
    {
        if (_throttle is not { } throttle)
        {
            return work;
        }

        return async ct =>
        {
            await throttle.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await work(ct).ConfigureAwait(false);
            }
            finally
            {
                throttle.Release();
            }
        };
    }

    /// <summary>
    /// Wraps a child's work so that a <see langword="null"/> task is reported as an <see cref="InvalidOperationException"/>
    /// rather than a <see cref="NullReferenceException"/> when the child awaits it. The throw happens inside the child, so
    /// it is recorded as that child's failure.
    /// </summary>
    private static Func<CancellationToken, Task> RejectNullTask(Func<CancellationToken, Task> work) => ct =>
        work(ct) ?? throw new InvalidOperationException(NullTaskMessage);

    /// <summary>
    /// Generic counterpart of <see cref="RejectNullTask(Func{CancellationToken, Task})"/> for value-producing children.
    /// </summary>
    private static Func<CancellationToken, Task<T>> RejectNullTask<T>(Func<CancellationToken, Task<T>> work) => ct =>
        work(ct) ?? throw new InvalidOperationException(NullTaskMessage);

    /// <summary>
    /// Throws <see cref="ObjectDisposedException"/> naming <see cref="TaskGroup"/> once the scope is fully closed. Spawning
    /// is still allowed while closing. Called with <c>_gate</c> held.
    /// </summary>
    private void ThrowIfDisposed()
    {
        if (_state == GroupState.Closed)
        {
            throw new ObjectDisposedException(nameof(TaskGroup));
        }
    }

    /// <summary>
    /// Generic counterpart of <see cref="Throttle(Func{CancellationToken, Task})"/> for value-producing children.
    /// </summary>
    private Func<CancellationToken, Task<T>> Throttle<T>(Func<CancellationToken, Task<T>> work)
    {
        if (_throttle is not { } throttle)
        {
            return work;
        }

        return async ct =>
        {
            await throttle.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                return await work(ct).ConfigureAwait(false);
            }
            finally
            {
                throttle.Release();
            }
        };
    }

    /// <summary>
    /// Runs when the deadline passes. Records a timeout unless the outer token was already cancelled, so an outer
    /// cancellation is never reported as a timeout. The linked <c>_cts</c> is cancelled by the link itself.
    /// </summary>
    private void OnDeadline()
    {
        if (!_outerToken.IsCancellationRequested)
        {
            _timedOut = true;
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
    /// <param name="child">The child to add.</param>
    /// <param name="lifecycle">The child's lifecycle; its token and recorded cancellation tell own cancellations from foreign ones.</param>
    private TChild Register<TChild>(TChild child, ChildLifecycle lifecycle) where TChild : IChildTask
    {
        _children.Add(child);

        child.Completion.ContinueWith(
            t => OnChildCompleted(child, lifecycle, t),
            CancellationToken.None,
            TaskContinuationOptions.None,
            TaskScheduler.Default);

        return child;
    }

    private void OnChildCompleted(IChildTask child, ChildLifecycle lifecycle, Task completion)
    {
        var cancelSiblings = false;

        lock (_gate)
        {
            _children.Remove(child);

            if (!completion.IsFaulted && !completion.IsCanceled)
            {
                return;
            }

            // A cancelled child has no exception on its task; without a recorded one it was cancelled before its work
            // threw, which can only come from its own token.
            var exception = completion.IsFaulted
                ? UnwrapSingle(completion.Exception!)
                : lifecycle.Cancellation ?? new OperationCanceledException(lifecycle.Token);

            // Own-cancellation is not a failure under either policy when the option says so.
            if (_options.IgnoreOwnCancellation && IsOwnCancellation(exception, lifecycle.Token))
            {
                return;
            }

            if (_options.FailurePolicy == FailurePolicy.CancelSiblings)
            {
                // The first real failure wins. Under this policy _failures never holds more than one entry, so
                // checking it under _gate keeps the decision exact when two children fault at the same time.
                if (_failures.Count > 0)
                {
                    return;
                }

                cancelSiblings = true;
            }

            // CollectAll: no cancellation; every real failure is kept, in the order it was observed.
            _failures.Add(new ChildFailure(child.Name, exception));
        }

        // Outside _gate: cancellation runs registered callbacks synchronously, and those must not run under the lock.
        if (cancelSiblings)
        {
            Cancel();
        }
    }

    /// <summary>
    /// Returns the original exception when <paramref name="aggregate"/> wraps exactly one, so a child's
    /// <c>ChildFailure.Exception</c> is the exception the child threw; otherwise returns the aggregate itself.
    /// </summary>
    private static Exception UnwrapSingle(AggregateException aggregate) =>
        aggregate.InnerExceptions.Count == 1 ? aggregate.InnerExceptions[0] : aggregate;

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="exception"/> is the <see cref="OperationCanceledException"/>
    /// a child throws in response to its own cancellation: either its own token was cancelled (through
    /// <see cref="IChildTask.Cancel"/> or the group), or the group (or the outer token) has been cancelled and the
    /// exception carries the group's token or the outer token. A cancellation tied to any other token is never own.
    /// Must be called with <c>_gate</c> held.
    /// </summary>
    /// <param name="exception">The exception the child completed with.</param>
    /// <param name="childToken">The child's own token.</param>
    private bool IsOwnCancellation(Exception exception, CancellationToken childToken)
    {
        if (exception is not OperationCanceledException canceled)
        {
            return false;
        }

        // Cancelling a single child does not cancel the group, so its own token is checked on its own.
        if (canceled.CancellationToken == childToken && childToken.IsCancellationRequested)
        {
            return true;
        }

        if (!_cts.IsCancellationRequested && !_outerToken.IsCancellationRequested)
        {
            return false;
        }

        // A child that passed the outer token straight through throws with that token, not the group's.
        if (_outerToken.IsCancellationRequested && canceled.CancellationToken == _outerToken)
        {
            return true;
        }

        return canceled.CancellationToken == _token;
    }
}
