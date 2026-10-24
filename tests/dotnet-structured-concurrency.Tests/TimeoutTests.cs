using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TimeoutTests
{
    private static readonly TimeSpan ShortTimeout = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan LongTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan AwaitLimit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Timeout_CancelsGroupToken()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { Timeout = ShortTimeout });
        var child = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "blocked");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => child.Completion.WaitAsync(AwaitLimit));

        Assert.True(child.Completion.IsCanceled);
        Assert.True(group.Token.IsCancellationRequested);

        await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));
    }

    [Fact]
    public async Task Timeout_DisposeThrowsTaskGroupException_ContainingTimeoutException()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { Timeout = ShortTimeout });
        var blocked = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "blocked");
        var other = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "other");

        var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));

        var failure = Assert.Single(exception.Failures);
        Assert.Null(failure.Name);
        Assert.IsType<TimeoutException>(failure.Exception);
        Assert.True(blocked.Completion.IsCanceled);
        Assert.True(other.Completion.IsCanceled);
    }

    [Fact]
    public async Task Timeout_NotReached_WhenChildrenFinishInTime()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { Timeout = LongTimeout });
        var first = group.Spawn(_ => Task.CompletedTask);
        var second = group.Spawn(_ => Task.FromResult(42));
        var token = group.Token;

        await group.DisposeAsync().AsTask().WaitAsync(AwaitLimit);

        Assert.True(first.IsCompleted);
        Assert.True(second.IsCompleted);
        Assert.Equal(42, await second.Result);
        Assert.False(token.IsCancellationRequested);
    }

    [Fact]
    public async Task Timeout_OuterTokenCancellation_IsNotReportedAsTimeout()
    {
        using var outer = new CancellationTokenSource();
        var group = TaskGroup.Open(new TaskGroupOptions { Timeout = LongTimeout }, outer.Token);
        var child = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "blocked");

        var token = group.Token;

        outer.Cancel();

        await group.DisposeAsync().AsTask().WaitAsync(AwaitLimit);

        Assert.True(child.Completion.IsCanceled);
        Assert.True(token.IsCancellationRequested);
    }
}
