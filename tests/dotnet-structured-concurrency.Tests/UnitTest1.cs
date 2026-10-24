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
}
