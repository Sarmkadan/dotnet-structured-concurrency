namespace StructuredConcurrency;

/// <summary>
/// A scope that owns a set of concurrently running child tasks. The scope guarantees that
/// no child outlives it: disposing the group awaits every child, and a failure in any child
/// cancels the siblings and is propagated to the owner.
/// </summary>
/// <remarks>
/// This is the .NET counterpart of a Trio "nursery" or a Swift <c>TaskGroup</c>. Children are
/// spawned with <see cref="Spawn(Func{CancellationToken, Task}, string?)"/>; the scope ends when
/// <see cref="IAsyncDisposable.DisposeAsync"/> completes.
/// </remarks>
public interface ITaskGroup : IAsyncDisposable
{
    /// <summary>
    /// Token that is cancelled when the group is cancelled, when a sibling faults (subject to
    /// <see cref="TaskGroupOptions.FailurePolicy"/>), or when the outer token passed at creation is cancelled.
    /// </summary>
    CancellationToken Token { get; }

    /// <summary>Number of children that have been spawned and have not yet completed.</summary>
    int ActiveCount { get; }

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
    IChildTask Spawn(Func<CancellationToken, Task> work, string? name = null);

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
    IChildTask<T> Spawn<T>(Func<CancellationToken, Task<T>> work, string? name = null);

    /// <summary>
    /// Requests cancellation of every child. Does not wait for them; awaiting completion is done by disposing the group.
    /// </summary>
    void Cancel();

    /// <summary>
    /// Waits until every currently spawned child has finished, without closing the scope.
    /// New children may still be spawned afterwards.
    /// </summary>
    /// <param name="cancellationToken">Token that aborts the wait (not the children).</param>
    Task WaitAllAsync(CancellationToken cancellationToken = default);
}
