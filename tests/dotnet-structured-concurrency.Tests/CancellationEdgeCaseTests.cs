using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class CancellationEdgeCaseTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Spawn_AfterGroupCancel_WorkNeverRuns_AndChildEndsCanceled()
    {
        var group = TaskGroup.Open();
        group.Cancel();
        var workRan = false;

        var child = group.Spawn(_ =>
        {
            workRan = true;
            return Task.CompletedTask;
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => child.Completion).WaitAsync(Bound);
        Assert.True(child.Completion.IsCanceled);
        await group.DisposeAsync().AsTask().WaitAsync(Bound);

        Assert.False(workRan);
    }

    [Fact]
    public async Task Open_WithAlreadyCancelledOuterToken_TokenIsCancelledImmediately()
    {
        using var outer = new CancellationTokenSource();
        outer.Cancel();

        var group = TaskGroup.Open(ct: outer.Token);

        Assert.True(group.Token.IsCancellationRequested);
        await group.DisposeAsync().AsTask().WaitAsync(Bound);
    }

    [Fact]
    public async Task Open_WithAlreadyCancelledOuterToken_SpawnedChildNeverRuns()
    {
        using var outer = new CancellationTokenSource();
        outer.Cancel();
        var group = TaskGroup.Open(ct: outer.Token);
        var workRan = false;

        var child = group.Spawn(_ =>
        {
            workRan = true;
            return Task.CompletedTask;
        });

        await group.DisposeAsync().AsTask().WaitAsync(Bound);

        Assert.False(workRan);
        Assert.True(child.Completion.IsCanceled);
    }

    [Fact]
    public async Task Open_WithAlreadyCancelledOuterToken_DisposeDoesNotThrow()
    {
        using var outer = new CancellationTokenSource();
        outer.Cancel();
        var group = TaskGroup.Open(ct: outer.Token);
        group.Spawn(_ => Task.CompletedTask);

        // A TaskGroupException here would mean the outer cancellation was reported as a failure.
        await group.DisposeAsync().AsTask().WaitAsync(Bound);
    }

    [Fact]
    public async Task Cancel_OnCompletedChild_IsNoOp()
    {
        var group = TaskGroup.Open();
        CancellationToken childToken = default;
        var child = group.Spawn(ct =>
        {
            childToken = ct;
            return Task.CompletedTask;
        });
        await child.Completion.WaitAsync(Bound);

        child.Cancel();

        Assert.True(child.Completion.IsCompletedSuccessfully);
        Assert.False(childToken.IsCancellationRequested);
        Assert.False(group.Token.IsCancellationRequested);
        await group.DisposeAsync().AsTask().WaitAsync(Bound);
    }

    [Fact]
    public async Task Child_ThrowsOperationCanceledWithNoneToken_WhileNothingCancelled_IsReported()
    {
        var group = TaskGroup.Open();
        group.Spawn(async _ =>
        {
            await Task.Yield();
            throw new OperationCanceledException(CancellationToken.None);
        }, "stray");

        var exception = await Assert.ThrowsAsync<TaskGroupException>(
            () => group.DisposeAsync().AsTask().WaitAsync(Bound));

        var failure = Assert.Single(exception.Failures);
        Assert.Equal("stray", failure.Name);
        Assert.IsType<OperationCanceledException>(failure.Exception);
    }

    [Fact]
    public async Task Cancel_MidRunUnderCollectAll_ChildrenHonouringToken_ProduceNoFailures()
    {
        var options = new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll };
        var group = TaskGroup.Open(options);
        var barrier = new StartBarrier(3);

        for (var i = 0; i < 3; i++)
        {
            group.Spawn(async ct =>
            {
                barrier.Signal();
                await Task.Delay(Timeout.Infinite, ct);
            });
        }

        await barrier.Completion.WaitAsync(Bound);
        group.Cancel();

        await group.DisposeAsync().AsTask().WaitAsync(Bound);
    }

    [Fact]
    public async Task Cancel_AfterDispose_DoesNotThrow()
    {
        var group = TaskGroup.Open();
        await group.DisposeAsync().AsTask().WaitAsync(Bound);

        var exception = Record.Exception(group.Cancel);

        Assert.Null(exception);
    }

    [Fact]
    public async Task Spawn_TwoChildrenFaultTogether_CancelSiblings_ReportsExactlyOneFailure()
    {
        for (var iteration = 0; iteration < 200; iteration++)
        {
            var group = TaskGroup.Open();
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var barrier = new StartBarrier(2);

            for (var i = 0; i < 2; i++)
            {
                group.Spawn(async _ =>
                {
                    barrier.Signal();
                    await gate.Task;
                });
            }

            await barrier.Completion.WaitAsync(Bound);
            gate.SetException(new InvalidOperationException($"boom {iteration}"));

            var exception = await Assert.ThrowsAsync<TaskGroupException>(
                () => group.DisposeAsync().AsTask().WaitAsync(Bound));
            Assert.Single(exception.Failures);
        }
    }

    /// <summary>Completes once <see cref="Signal"/> has been called <c>count</c> times.</summary>
    private sealed class StartBarrier
    {
        private readonly TaskCompletionSource _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _remaining;

        public StartBarrier(int count) => _remaining = count;

        public Task Completion => _done.Task;

        public void Signal()
        {
            if (Interlocked.Decrement(ref _remaining) == 0)
            {
                _done.TrySetResult();
            }
        }
    }
}
