using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TaskGroupDisposeTests
{
    [Fact]
    public async Task DisposeAsync_DoesNotReturn_UntilLastChildFinishes()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var group = TaskGroup.Open();
        var child = group.Spawn(async _ => await release.Task);

        var disposal = group.DisposeAsync().AsTask();

        // The gate is still closed, so disposal must still be waiting for the child.
        Assert.False(disposal.IsCompleted);

        release.SetResult();
        await disposal.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(child.IsCompleted);
    }

    [Fact]
    public async Task DisposeAsync_AwaitsChildrenSpawnedByChildren()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var grandchildFinished = false;
        var group = TaskGroup.Open();

        var parent = group.Spawn(_ =>
        {
            group.Spawn(async _ =>
            {
                await release.Task;
                grandchildFinished = true;
            }, "grandchild");

            return Task.CompletedTask;
        }, "parent");

        // The parent has returned, but the grandchild it spawned is still gated.
        await parent.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        var disposal = group.DisposeAsync().AsTask();

        Assert.False(disposal.IsCompleted);

        release.SetResult();
        await disposal.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(grandchildFinished);
    }

    [Fact]
    public async Task DisposeAsync_ChildSpawnsDuringDrain_NewChildIsAwaited()
    {
        var releaseChild = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGrandchild = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var grandchildSpawned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var grandchildFinished = false;
        var group = TaskGroup.Open();

        group.Spawn(async _ =>
        {
            await releaseChild.Task;
            group.Spawn(async _ =>
            {
                await releaseGrandchild.Task;
                grandchildFinished = true;
            }, "grandchild");
            grandchildSpawned.SetResult();
        }, "child");

        var disposal = group.DisposeAsync().AsTask();

        // The owner is draining, so the child is still allowed to spawn.
        releaseChild.SetResult();
        await grandchildSpawned.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.False(disposal.IsCompleted);

        releaseGrandchild.SetResult();
        await disposal.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(grandchildFinished);
    }

    [Fact]
    public async Task DisposeAsync_SpawnAfterFullyClosed_ThrowsObjectDisposedException()
    {
        var group = TaskGroup.Open();
        group.Spawn(_ => Task.CompletedTask);

        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        var ex = Assert.Throws<ObjectDisposedException>(() => group.Spawn(_ => Task.CompletedTask));
        Assert.Equal(nameof(TaskGroup), ex.ObjectName);
    }

    [Fact]
    public async Task WaitAllAsync_DuringDrain_ThrowsObjectDisposedException()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var group = TaskGroup.Open();
        group.Spawn(async _ => await release.Task);

        var disposal = group.DisposeAsync().AsTask();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => group.WaitAllAsync()).WaitAsync(TimeSpan.FromSeconds(10));

        release.SetResult();
        await disposal.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task DisposeAsync_CalledTwice_IsNoOp()
    {
        var group = TaskGroup.Open();
        group.Spawn(_ => Task.CompletedTask);

        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(0, group.ActiveCount);
    }

    [Fact]
    public async Task DisposeAsync_WithOuterTokenCancelled_DoesNotThrow_WhenChildrenHonourToken()
    {
        using var outer = new CancellationTokenSource();
        var group = TaskGroup.Open(ct: outer.Token);
        var child = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "cooperative");

        outer.Cancel();

        // Cancellation is the group's own and the child honours it, so disposal completes without throwing.
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(child.Completion.IsCanceled);
    }

    [Fact]
    public async Task DisposeAsync_ViaAwaitUsing_PropagatesTaskGroupException()
    {
        var thrown = await Assert.ThrowsAsync<TaskGroupException>(async () =>
        {
            await using var group = TaskGroup.Open();
            group.Spawn(_ => Task.FromException(new InvalidOperationException("boom")), "faulty");
        });

        var failure = Assert.Single(thrown.Failures);
        Assert.Equal("faulty", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }
}
