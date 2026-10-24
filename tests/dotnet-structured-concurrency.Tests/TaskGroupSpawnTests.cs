using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TaskGroupSpawnTests
{
    [Fact]
    public async Task Spawn_PassesGroupToken_ToChild()
    {
        var group = TaskGroup.Open();
        var started = new TaskCompletionSource();
        CancellationToken childToken = default;

        var child = group.Spawn(async ct =>
        {
            childToken = ct;
            started.SetResult();
            await Task.Delay(Timeout.Infinite, ct);
        });

        // Cancel only once the child has captured its token; before that childToken is still default.
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.False(childToken.IsCancellationRequested);

        group.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => child.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(childToken.IsCancellationRequested);
    }

    [Fact]
    public async Task Spawn_MultipleChildren_AllComplete()
    {
        var group = TaskGroup.Open();
        var completed = 0;

        for (var i = 0; i < 20; i++)
        {
            group.Spawn(async _ =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            });
        }

        await group.WaitAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(20, Volatile.Read(ref completed));
        Assert.Equal(0, group.ActiveCount);
    }

    [Fact]
    public async Task Spawn_FromInsideChild_IsAllowedWhileOpen()
    {
        var group = TaskGroup.Open();
        var completed = 0;
        var siblingSpawned = new TaskCompletionSource();

        group.Spawn(async _ =>
        {
            group.Spawn(async siblingToken =>
            {
                await Task.Yield();
                Interlocked.Increment(ref completed);
            });
            siblingSpawned.SetResult();

            await Task.Yield();
            Interlocked.Increment(ref completed);
        });

        // Dispose closes the scope, so wait until the parent has spawned its sibling before closing it.
        await siblingSpawned.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(2, Volatile.Read(ref completed));
    }

    [Fact]
    public async Task Spawn_AfterDisposeAsync_ThrowsObjectDisposedException()
    {
        var group = TaskGroup.Open();
        await group.DisposeAsync();

        var ex = Assert.Throws<ObjectDisposedException>(() => group.Spawn(_ => Task.CompletedTask));
        Assert.Equal(nameof(TaskGroup), ex.ObjectName);
    }

    [Fact]
    public async Task SpawnT_AfterDisposeAsync_ThrowsObjectDisposedException()
    {
        var group = TaskGroup.Open();
        await group.DisposeAsync();

        var ex = Assert.Throws<ObjectDisposedException>(() => group.Spawn(_ => Task.FromResult(1)));
        Assert.Equal(nameof(TaskGroup), ex.ObjectName);
    }

    [Fact]
    public async Task Spawn_NullWork_ThrowsArgumentNullException_AndDoesNotRegisterChild()
    {
        var group = TaskGroup.Open();
        var release = new TaskCompletionSource();
        var existing = group.Spawn(async _ => await release.Task);

        var ex = Assert.Throws<ArgumentNullException>(() => group.Spawn(null!, "rejected"));

        Assert.Equal("work", ex.ParamName);
        Assert.Equal(1, group.ActiveCount);

        release.SetResult();
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(existing.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public void SpawnT_NullWork_ThrowsArgumentNullException()
    {
        var group = TaskGroup.Open();

        var ex = Assert.Throws<ArgumentNullException>(() => group.Spawn<int>(null!));

        Assert.Equal("work", ex.ParamName);
    }

    [Fact]
    public async Task Spawn_WorkReturningNullTask_ReportsInvalidOperationException()
    {
        var group = TaskGroup.Open();

        var child = group.Spawn(_ => null!, "nullTask");

        await Assert.ThrowsAsync<InvalidOperationException>(() => child.Completion.WaitAsync(TimeSpan.FromSeconds(10)));

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("nullTask", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }

    [Fact]
    public async Task SpawnT_WorkReturningNullTask_ReportsInvalidOperationException()
    {
        var group = TaskGroup.Open();

        var child = group.Spawn<int>(_ => null!, "nullTask");

        await Assert.ThrowsAsync<InvalidOperationException>(() => child.Result.WaitAsync(TimeSpan.FromSeconds(10)));

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("nullTask", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }

    [Fact]
    public async Task SpawnT_FaultingChild_ResultTaskIsFaulted_AndDisposeThrowsTaskGroupException()
    {
        var group = TaskGroup.Open();

        var child = group.Spawn<int>(_ => Task.FromException<int>(new InvalidOperationException("boom")), "faulting");

        await Assert.ThrowsAsync<InvalidOperationException>(() => child.Result.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(child.Result.IsFaulted);

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("faulting", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }
}
