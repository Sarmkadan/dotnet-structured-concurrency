using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class MaxConcurrencyTests
{
    [Fact]
    public async Task MaxConcurrency_LimitsSimultaneousChildren()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { MaxConcurrency = 2 });
        var gate = new TaskCompletionSource();
        var limitReached = new TaskCompletionSource();
        var running = 0;
        var entered = 0;
        var maxRunning = 0;
        var maxLock = new object();

        for (var i = 0; i < 8; i++)
        {
            group.Spawn(async ct =>
            {
                var now = Interlocked.Increment(ref running);
                lock (maxLock)
                {
                    maxRunning = Math.Max(maxRunning, now);
                }

                if (Interlocked.Increment(ref entered) == 2)
                {
                    limitReached.SetResult();
                }

                await gate.Task.WaitAsync(ct);
                Interlocked.Decrement(ref running);
            });
        }

        // Two children hold the slots; the other six are queued until the gate opens.
        await limitReached.Task.WaitAsync(TimeSpan.FromSeconds(10));
        gate.SetResult();
        await group.DisposeAsync();

        int observedMax;
        lock (maxLock)
        {
            observedMax = maxRunning;
        }

        Assert.True(observedMax <= 2, $"Expected at most 2 simultaneous children, observed {observedMax}.");
    }

    [Fact]
    public async Task MaxConcurrency_QueuedChildren_CountInActiveCount()
    {
        await using var group = TaskGroup.Open(new TaskGroupOptions { MaxConcurrency = 1 });
        var gate = new TaskCompletionSource();

        try
        {
            for (var i = 0; i < 3; i++)
            {
                group.Spawn(async ct => await gate.Task.WaitAsync(ct));
            }

            // One child runs and two are queued; queued children have not completed, so all three are active.
            Assert.Equal(3, group.ActiveCount);
        }
        finally
        {
            // Released even when the assertion fails, so disposing the group does not wait on a closed gate.
            gate.TrySetResult();
        }
    }

    [Fact]
    public async Task MaxConcurrency_QueuedChild_CanBeCancelledBeforeStarting()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { MaxConcurrency = 1 });
        var firstGate = new TaskCompletionSource();
        var firstStarted = new TaskCompletionSource();
        var secondStarted = false;

        var first = group.Spawn(async ct =>
        {
            firstStarted.SetResult();
            await firstGate.Task.WaitAsync(ct);
        }, "first");

        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var second = group.Spawn(_ =>
        {
            secondStarted = true;
            return Task.CompletedTask;
        }, "second");

        second.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(second.Completion.IsCanceled);
        Assert.False(secondStarted);
        Assert.False(first.IsCompleted);

        firstGate.SetResult();
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(first.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task MaxConcurrency_Null_IsUnbounded()
    {
        await using var group = TaskGroup.Open(new TaskGroupOptions { MaxConcurrency = null });
        var allEntered = new TaskCompletionSource();
        var entered = 0;
        var gate = new TaskCompletionSource();

        try
        {
            for (var i = 0; i < 10; i++)
            {
                group.Spawn(async ct =>
                {
                    if (Interlocked.Increment(ref entered) == 10)
                    {
                        allEntered.SetResult();
                    }

                    await gate.Task.WaitAsync(ct);
                });
            }

            // Every child must be running at once; a bounded group would never reach ten entries and this would time out.
            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(10, Volatile.Read(ref entered));
        }
        finally
        {
            gate.TrySetResult();
        }
    }
}
