using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class ChildTaskTests
{
    [Fact]
    public async Task Spawn_WithName_ExposesName()
    {
        await using var group = TaskGroup.Open();

        var named = group.Spawn(_ => Task.CompletedTask, "fetch");
        var unnamed = group.Spawn(_ => Task.CompletedTask);

        Assert.Equal("fetch", named.Name);
        Assert.Null(unnamed.Name);
    }

    [Fact]
    public async Task IsCompleted_FalseWhileRunning_TrueAfterCompletion()
    {
        await using var group = TaskGroup.Open();
        var release = new TaskCompletionSource();
        var child = group.Spawn(async _ => await release.Task);

        Assert.False(child.IsCompleted);

        release.SetResult();
        await child.Completion.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(child.IsCompleted);
    }

    [Fact]
    public async Task Cancel_CancelsOnlyThatChild_SiblingKeepsRunning()
    {
        var group = TaskGroup.Open();
        var first = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "first");
        var sibling = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "sibling");

        first.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(first.Completion.IsCanceled);
        Assert.False(sibling.IsCompleted);
        Assert.False(group.Token.IsCancellationRequested);

        group.Cancel();
        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(sibling.Completion.IsCanceled);
    }

    [Fact]
    public async Task Result_ReturnsValue_ForTypedChild()
    {
        await using var group = TaskGroup.Open();

        IChildTask<string> child = group.Spawn(_ => Task.FromResult("payload"), "typed");

        Assert.Equal("typed", child.Name);
        Assert.Equal("payload", await child.Result.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(child.IsCompleted);
    }
}
