using System.Runtime.CompilerServices;
using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class RunAsyncScopeTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task RunAsync_BodyThrowsOperationCanceled_RethrowsItAndAwaitsChildren()
    {
        using var outer = new CancellationTokenSource();
        IChildTask? child = null;

        var task = TaskGroup.RunAsync(group =>
        {
            child = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "waiting");
            outer.Cancel();
            group.Token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }, ct: outer.Token);

        var ex = await Assert.ThrowsAsync<OperationCanceledException>(() => task.WaitAsync(Bound));

        Assert.NotNull(child);
        Assert.True(child.Completion.IsCanceled);
    }

    [Fact]
    public async Task RunAsync_BodyThrowsSynchronously_ReturnsFaultedTaskWithBodyException()
    {
        Task? task = null;

        // Block lambda binds to Action, so Record.Exception(Func<Task>) (obsolete for async code) is not chosen.
        var syncException = Record.Exception(() => { task = TaskGroup.RunAsync(group => throw new InvalidOperationException("sync")); });

        Assert.Null(syncException);
        await Assert.ThrowsAsync<InvalidOperationException>(() => task!.WaitAsync(Bound));
    }

    [Fact]
    public async Task RunAsyncT_ChildFaultsAfterBodyReturns_ThrowsTaskGroupExceptionAndDiscardsValue()
    {
        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => TaskGroup.RunAsync(group =>
        {
            group.Spawn(async _ =>
            {
                await Task.Yield();
                throw new IOException("child");
            }, "late");

            return Task.FromResult(42);
        }).WaitAsync(Bound));

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("late", failure.Name);
        Assert.IsType<IOException>(failure.Exception);
    }

    [Fact]
    public async Task RunAsync_BodyThrows_PreservesStackTraceOfThrowingMethod()
    {
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => TaskGroup.RunAsync(async group =>
        {
            await Task.Yield();
            ThrowFromNamedMethod();
        }).WaitAsync(Bound));

        Assert.NotNull(ex.StackTrace);
        Assert.Contains(nameof(ThrowFromNamedMethod), ex.StackTrace);
    }

    [Fact]
    public async Task RunAsyncT_BodyThrowsAndChildFaults_ThrowsAggregateWithTaskGroupExceptionSecond()
    {
        Func<ITaskGroup, Task<int>> body = async group =>
        {
            var started = new TaskCompletionSource();
            group.Spawn(async _ =>
            {
                started.SetResult();
                await Task.Yield();
                throw new IOException("child");
            }, "failing");

            await started.Task.WaitAsync(Bound);
            throw new InvalidOperationException("body");
        };

        var ex = await Assert.ThrowsAsync<AggregateException>(() => TaskGroup.RunAsync(body).WaitAsync(Bound));

        Assert.Equal(2, ex.InnerExceptions.Count);
        Assert.IsType<InvalidOperationException>(ex.InnerExceptions[0]);
        Assert.IsType<TaskGroupException>(ex.InnerExceptions[1]);
    }

    [Fact]
    public void RunAsyncT_NullBody_ThrowsArgumentNullExceptionSynchronously()
    {
        // The lambda binds to Action, so a Task returned by RunAsync would not be caught by Assert.Throws: the test
        // fails if the throw is deferred. xUnit2014 cannot tell the discarded Task is intentional, hence the suppression.
#pragma warning disable xUnit2014
        Assert.Throws<ArgumentNullException>(() => { TaskGroup.RunAsync<int>(null!); });
#pragma warning restore xUnit2014
    }

    [Fact]
    public async Task RunAsync_InvalidOptions_ThrowsFromReturnedTaskNotSynchronously()
    {
        // Unlike Open, which validates before returning, RunAsync validates inside its async scope, so the
        // ArgumentOutOfRangeException surfaces through the returned task.
        Task? task = null;

        var syncException = Record.Exception(() => { task = TaskGroup.RunAsync(_ => Task.CompletedTask, new TaskGroupOptions { MaxConcurrency = 0 }); });

        Assert.Null(syncException);
        var ex = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => task!.WaitAsync(Bound));
        Assert.Equal("MaxConcurrency", ex.ParamName);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowFromNamedMethod() => throw new InvalidOperationException("body");
}
