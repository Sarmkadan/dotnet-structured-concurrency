using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TokenLifetimeTests
{
    [Fact]
    public async Task Token_AfterDispose_DoesNotThrow_AndIsCancelledOrStable()
    {
        var group = TaskGroup.Open();
        await group.DisposeAsync();

        var token = group.Token;
        var again = group.Token;

        Assert.Equal(token, again);
    }

    [Fact]
    public async Task OuterTokenCancellation_ChildUsingOuterTokenDirectly_IsNotReported()
    {
        using var outer = new CancellationTokenSource();
        var group = TaskGroup.Open(ct: outer.Token);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        group.Spawn(async _ =>
        {
            started.SetResult();
            await Task.Delay(Timeout.Infinite, outer.Token);
        }, "delay");
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        outer.Cancel();

        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task OuterTokenCancellation_WithIgnoreOwnCancellationFalse_IsReported()
    {
        using var outer = new CancellationTokenSource();
        var options = new TaskGroupOptions { IgnoreOwnCancellation = false };
        var group = TaskGroup.Open(options, outer.Token);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        group.Spawn(async _ =>
        {
            started.SetResult();
            await Task.Delay(Timeout.Infinite, outer.Token);
        }, "delay");
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        outer.Cancel();

        var exception = await Assert.ThrowsAsync<TaskGroupException>(
            () => group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)));
        var failure = Assert.Single(exception.Failures);
        Assert.IsAssignableFrom<OperationCanceledException>(failure.Exception);
    }

    [Fact]
    public async Task AbandonedChild_LateCancellation_DoesNotRaiseUnobservedTaskException()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.FromMilliseconds(20) };
        var group = TaskGroup.Open(options);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var child = group.Spawn(async _ =>
        {
            started.SetResult();
            await release.Task;
            throw new OperationCanceledException(group.Token);
        }, "stubborn");
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        group.Cancel();
        await Assert.ThrowsAsync<TaskGroupException>(
            () => group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)));

        var unobserved = false;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e) => unobserved = true;
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            release.SetResult();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => child.Completion).WaitAsync(TimeSpan.FromSeconds(10));

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        Assert.False(unobserved);
    }
}
