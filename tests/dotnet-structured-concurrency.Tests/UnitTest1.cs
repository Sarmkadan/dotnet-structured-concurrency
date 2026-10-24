using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TaskGroupTests
{
    [Fact]
    public void Open_ReturnsGroupWithLiveToken()
    {
        using var cts = new CancellationTokenSource();
        var group = TaskGroup.Open(ct: cts.Token);

        Assert.False(group.Token.IsCancellationRequested);
        cts.Cancel();
        Assert.True(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task Spawn_RunsWorkAndCompletes()
    {
        var group = TaskGroup.Open();
        var ran = false;

        var child = group.Spawn(_ =>
        {
            ran = true;
            return Task.CompletedTask;
        });

        await child.Completion;

        Assert.True(ran);
        Assert.True(child.IsCompleted);
    }

    [Fact]
    public async Task SpawnT_ReturnsValue_ViaResult()
    {
        var group = TaskGroup.Open();

        var child = group.Spawn(_ => Task.FromResult(42));

        Assert.Equal(42, await child.Result);
    }

    [Fact]
    public void Cancel_CancelsGroupToken_AndIsIdempotent()
    {
        var group = TaskGroup.Open();

        Assert.False(group.Token.IsCancellationRequested);
        group.Cancel();
        Assert.True(group.Token.IsCancellationRequested);
        group.Cancel();
        Assert.True(group.Token.IsCancellationRequested);
    }

    [Fact]
    public void ActiveCount_IsZero_ForFreshGroup()
    {
        var group = TaskGroup.Open();

        Assert.Equal(0, group.ActiveCount);
    }

    [Fact]
    public async Task ActiveCount_DropsToZero_AfterChildrenComplete()
    {
        var group = TaskGroup.Open();
        var release = new TaskCompletionSource();

        var child = group.Spawn(async _ => await release.Task);

        Assert.Equal(1, group.ActiveCount);

        release.SetResult();
        await child.Completion;

        Assert.Equal(0, group.ActiveCount);
    }

    [Fact]
    public async Task WaitAllAsync_ReturnsWhenChildrenDone()
    {
        var group = TaskGroup.Open();
        var release = new TaskCompletionSource();
        var child = group.Spawn(async _ => await release.Task);

        var wait = group.WaitAllAsync();

        Assert.False(wait.IsCompleted);
        release.SetResult();
        await wait.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(child.IsCompleted);
        Assert.Equal(0, group.ActiveCount);
    }

    [Fact]
    public async Task WaitAllAsync_AbortsOnToken_WithoutCancellingChildren()
    {
        var group = TaskGroup.Open();
        var release = new TaskCompletionSource();
        var child = group.Spawn(async _ => await release.Task);
        using var abort = new CancellationTokenSource();

        var wait = group.WaitAllAsync(abort.Token);
        abort.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
        Assert.False(group.Token.IsCancellationRequested);
        Assert.False(child.IsCompleted);

        release.SetResult();
        await child.Completion;

        Assert.True(child.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task WaitAllAsync_AfterDispose_ThrowsObjectDisposedException()
    {
        var group = TaskGroup.Open();
        await group.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => group.WaitAllAsync());
    }

    [Fact]
    public void RunAsync_NullBody_ThrowsSynchronously()
    {
        // Block lambda binds to Action, so the throw is expected synchronously. xUnit2014 cannot tell that RunAsync's
        // Task is only discarded here, so it is suppressed for this line: the point of the test is the synchronous throw.
#pragma warning disable xUnit2014
        Assert.Throws<ArgumentNullException>(() => { TaskGroup.RunAsync(null!); });
#pragma warning restore xUnit2014
    }

    [Fact]
    public async Task DisposeAsync_AwaitsAllChildren()
    {
        var group = TaskGroup.Open();
        var release = new TaskCompletionSource();
        var child = group.Spawn(async _ => await release.Task);

        var dispose = group.DisposeAsync().AsTask();

        Assert.False(dispose.IsCompleted);
        Assert.False(child.IsCompleted);

        release.SetResult();
        await dispose.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(child.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task DisposeAsync_ThrowsTaskGroupException_WhenChildFaulted()
    {
        var group = TaskGroup.Open();
        group.Spawn(_ => Task.FromException(new InvalidOperationException("boom")), "failing");

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask());

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("failing", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }

    [Fact]
    public async Task CancelSiblings_FirstFaultCancelsToken_AndOnlyFirstIsReported()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CancelSiblings });
        var releaseFirst = new TaskCompletionSource();
        var releaseSecond = new TaskCompletionSource();

        var sibling = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "sibling");
        group.Spawn(async _ =>
        {
            await releaseFirst.Task;
            throw new InvalidOperationException("first");
        }, "first");
        group.Spawn(async _ =>
        {
            await releaseSecond.Task;
            throw new IOException("second");
        }, "second");

        releaseFirst.SetResult();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => sibling.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(group.Token.IsCancellationRequested);

        releaseSecond.SetResult();
        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask());

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("first", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }

    [Fact]
    public async Task CollectAll_LetsSiblingsFinish_AndAggregatesAllFailures()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll });
        var release = new TaskCompletionSource();
        var reached = new TaskCompletionSource();

        var first = group.Spawn(_ => Task.FromException(new InvalidOperationException("first")), "first");
        var second = group.Spawn(_ => Task.FromException(new IOException("second")), "second");
        var survivor = group.Spawn(async ct =>
        {
            await release.Task;

            // Would throw if the group had been cancelled by the faults above.
            ct.ThrowIfCancellationRequested();
            reached.SetResult();
        }, "survivor");

        // Release the survivor only once both faults have finished, so it runs after they are recorded.
        await Task.WhenAll(first.Completion.ContinueWith(_ => { }), second.Completion.ContinueWith(_ => { }));
        release.SetResult();
        await survivor.Completion;

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask());

        Assert.True(reached.Task.IsCompletedSuccessfully);
        Assert.Equal(2, ex.Failures.Count);
        Assert.Equal(2, ex.InnerExceptions.Count);
        Assert.Contains(ex.Failures, f => f.Name == "first" && f.Exception is InvalidOperationException);
        Assert.Contains(ex.Failures, f => f.Name == "second" && f.Exception is IOException);
        Assert.Equal(ex.Failures.Select(f => f.Exception), ex.InnerExceptions);
    }

    [Fact]
    public async Task RunAsync_ClosesScope_AfterBody()
    {
        var finished = false;

        await TaskGroup.RunAsync(group =>
        {
            group.Spawn(async ct =>
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
                finished = true;
            });

            return Task.CompletedTask;
        });

        Assert.True(finished);
    }

    [Fact]
    public async Task RunAsync_BodyThrows_CancelsChildrenAndRethrowsBodyException()
    {
        IChildTask? child = null;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => TaskGroup.RunAsync(group =>
        {
            child = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct));
            throw new InvalidOperationException("body");
        }));

        Assert.Equal("body", ex.Message);
        Assert.NotNull(child);
        Assert.True(child.Completion.IsCanceled);
    }

    [Fact]
    public async Task RunAsync_BodyAndChildFault_ThrowsAggregateWithBothInners()
    {
        var ex = await Assert.ThrowsAsync<AggregateException>(() => TaskGroup.RunAsync(async group =>
        {
            // Wait until the child runs: a child cancelled before it starts never faults, so the test would race the cancel.
            var started = new TaskCompletionSource();
            group.Spawn(async _ =>
            {
                started.SetResult();
                await Task.Yield();
                throw new IOException("child");
            }, "failing");
            await started.Task;
            throw new InvalidOperationException("body");
        }));

        Assert.Equal(2, ex.InnerExceptions.Count);
        Assert.IsType<InvalidOperationException>(ex.InnerExceptions[0]);
        Assert.IsType<TaskGroupException>(ex.InnerExceptions[1]);
    }

    [Fact]
    public async Task RunAsyncT_ReturnsBodyValue()
    {
        var value = await TaskGroup.RunAsync(group =>
        {
            group.Spawn(async ct => await Task.Delay(TimeSpan.FromMilliseconds(10), ct));

            return Task.FromResult(42);
        });

        Assert.Equal(42, value);
    }

    [Fact]
    public async Task MaxConcurrency_NeverRunsMoreThanLimit()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { MaxConcurrency = 3 });
        var gate = new TaskCompletionSource();
        var limitReached = new TaskCompletionSource();
        var running = 0;
        var entered = 0;
        var maxRunning = 0;
        var maxLock = new object();

        for (var i = 0; i < 10; i++)
        {
            group.Spawn(async ct =>
            {
                var now = Interlocked.Increment(ref running);
                lock (maxLock)
                {
                    maxRunning = Math.Max(maxRunning, now);
                }

                if (Interlocked.Increment(ref entered) == 3)
                {
                    limitReached.SetResult();
                }

                await gate.Task.WaitAsync(ct);
                Interlocked.Decrement(ref running);
            });
        }

        // Three children hold the slots; the other seven are queued until the gate opens.
        await limitReached.Task.WaitAsync(TimeSpan.FromSeconds(10));
        gate.SetResult();
        await group.DisposeAsync();

        int observedMax;
        lock (maxLock)
        {
            observedMax = maxRunning;
        }

        Assert.Equal(3, observedMax);
        Assert.Equal(10, entered);
    }

    [Fact]
    public async Task Timeout_CancelsChildren_AndSurfacesTimeoutException()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { Timeout = TimeSpan.FromMilliseconds(50) });
        var child = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "slow");

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => child.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
        var failure = Assert.Single(ex.Failures);
        Assert.Null(failure.Name);
        Assert.IsType<TimeoutException>(failure.Exception);
    }

    [Fact]
    public async Task Timeout_OuterCancellation_IsNotReportedAsTimeout()
    {
        using var outer = new CancellationTokenSource();
        var group = TaskGroup.Open(new TaskGroupOptions { Timeout = TimeSpan.FromMilliseconds(50) }, outer.Token);
        group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "slow");

        outer.Cancel();

        await group.DisposeAsync();
    }

    [Fact]
    public async Task ShutdownGracePeriod_StopsWaiting_ForChildIgnoringToken()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.FromMilliseconds(50) });
        var neverCompleted = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        try
        {
            var child = group.Spawn(async _ =>
            {
                started.SetResult();
                await neverCompleted.Task;
            }, "stubborn");

            // Cancel only once the child is running; a child cancelled before it starts never runs at all.
            await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            group.Cancel();

            var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));

            var failure = Assert.Single(ex.Failures);
            Assert.Equal("stubborn", failure.Name);
            Assert.IsType<TimeoutException>(failure.Exception);
            Assert.False(child.IsCompleted);
        }
        finally
        {
            neverCompleted.SetResult();
        }
    }

    [Fact]
    public async Task OwnCancellation_IsNotReported_ByDefault()
    {
        var group = TaskGroup.Open();
        var started = new TaskCompletionSource();
        var child = group.Spawn(async ct =>
        {
            started.SetResult();
            await Task.Delay(Timeout.Infinite, ct);
        }, "cancelled");

        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        group.Cancel();

        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(child.Completion.IsCanceled);
    }

    [Fact]
    public async Task OwnCancellation_IsReported_WhenOptionDisabled()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { IgnoreOwnCancellation = false });
        var started = new TaskCompletionSource();
        group.Spawn(async ct =>
        {
            started.SetResult();
            await Task.Delay(Timeout.Infinite, ct);
        }, "cancelled");

        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        group.Cancel();

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("cancelled", failure.Name);
        Assert.IsAssignableFrom<OperationCanceledException>(failure.Exception);
    }

    [Fact]
    public async Task ForeignCancellation_IsReported()
    {
        using var foreign = new CancellationTokenSource();
        var group = TaskGroup.Open();
        group.Spawn(async _ =>
        {
            await Task.Yield();
            throw new OperationCanceledException(foreign.Token);
        }, "foreign");

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("foreign", failure.Name);
        Assert.IsAssignableFrom<OperationCanceledException>(failure.Exception);
    }
}
