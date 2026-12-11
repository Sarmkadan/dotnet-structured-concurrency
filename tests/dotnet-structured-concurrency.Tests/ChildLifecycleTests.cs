using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class ChildLifecycleTests
{
    [Fact]
    public async Task Cancel_CallbackWaitsForRelease_DoesNotDeadlock()
    {
        var group = TaskGroup.Open();
        var registered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workMayFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseObserved = new ManualResetEventSlim(false);
        var sawRelease = false;

        var child = group.Spawn(async ct =>
        {
            ct.Register(() =>
            {
                workMayFinish.TrySetResult();
                sawRelease = releaseObserved.Wait(TimeSpan.FromSeconds(5));
            });
            registered.SetResult();
            await workMayFinish.Task;
        });

        await registered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        // Completion is set after the child's finally has run Release, so this fires only once Release has returned.
        _ = child.Completion.ContinueWith(_ => releaseObserved.Set(), TaskScheduler.Default);

        child.Cancel();
        await child.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(sawRelease);
    }

    [Fact]
    public async Task Cancel_AfterRelease_IsNoOp()
    {
        var group = TaskGroup.Open();
        CancellationToken childToken = default;

        var child = group.Spawn(ct =>
        {
            childToken = ct;
            return Task.CompletedTask;
        });
        await child.Completion.WaitAsync(TimeSpan.FromSeconds(10));

        child.Cancel();

        Assert.True(child.Completion.IsCompletedSuccessfully);
        Assert.False(childToken.IsCancellationRequested);
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task Cancel_ConcurrentWithRelease_NeverThrows()
    {
        var group = TaskGroup.Open();

        for (var i = 0; i < 1000; i++)
        {
            var child = group.Spawn(async _ => await Task.Yield());
            Parallel.Invoke(
                child.Cancel,
                () => child.Completion.ContinueWith(static _ => { }, TaskScheduler.Default).Wait());
        }

        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }
}
