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
