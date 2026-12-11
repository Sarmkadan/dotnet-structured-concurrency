using System.Diagnostics;
using System.Globalization;
using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TimeoutGraceCombinationTests
{
    private static readonly TimeSpan AwaitLimit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Timeout_WithGracePeriod_StubbornChild_ReportsAbandonmentThenTimeout()
    {
        var group = TaskGroup.Open(new TaskGroupOptions
        {
            Timeout = TimeSpan.FromMilliseconds(200),
            ShutdownGracePeriod = TimeSpan.FromMilliseconds(50),
        });
        var neverCompleted = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        try
        {
            group.Spawn(async _ =>
            {
                started.SetResult();
                await neverCompleted.Task;
            }, "stubborn");

            await started.Task.WaitAsync(AwaitLimit);

            var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));

            Assert.Equal(2, exception.Failures.Count);
            Assert.Equal("stubborn", exception.Failures[0].Name);
            Assert.IsType<TimeoutException>(exception.Failures[0].Exception);
            Assert.Null(exception.Failures[1].Name);
            Assert.IsType<TimeoutException>(exception.Failures[1].Exception);
        }
        finally
        {
            neverCompleted.SetResult();
        }
    }

    [Fact]
    public async Task Timeout_CollectAll_FaultBeforeDeadline_ReportsChildFaultThenTimeout()
    {
        var group = TaskGroup.Open(new TaskGroupOptions
        {
            FailurePolicy = FailurePolicy.CollectAll,
            Timeout = TimeSpan.FromMilliseconds(200),
        });
        var faulty = group.Spawn(_ => throw new InvalidOperationException("boom"), "faulty");
        group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "blocked");

        await Assert.ThrowsAnyAsync<InvalidOperationException>(() => faulty.Completion.WaitAsync(AwaitLimit));

        var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));

        Assert.Equal(2, exception.Failures.Count);
        Assert.Equal("faulty", exception.Failures[0].Name);
        Assert.IsType<InvalidOperationException>(exception.Failures[0].Exception);
        Assert.Null(exception.Failures[1].Name);
        Assert.IsType<TimeoutException>(exception.Failures[1].Exception);
    }

    [Fact]
    public async Task ShutdownGracePeriod_Zero_AfterCancel_AbandonsStubbornChildPromptly()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.Zero });
        var neverCompleted = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        try
        {
            group.Spawn(async _ =>
            {
                started.SetResult();
                await neverCompleted.Task;
            }, "stubborn");

            await started.Task.WaitAsync(AwaitLimit);
            group.Cancel();

            var stopwatch = Stopwatch.StartNew();
            var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));
            stopwatch.Stop();

            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(1), $"Disposal took {stopwatch.Elapsed}.");
            var failure = Assert.Single(exception.Failures);
            Assert.Equal("stubborn", failure.Name);
            Assert.IsType<TimeoutException>(failure.Exception);
        }
        finally
        {
            neverCompleted.SetResult();
        }
    }

    [Fact]
    public async Task ShutdownGracePeriod_NeverCancelled_DisposeWaitsForSlowChild_ReportsNothing()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.FromMilliseconds(50) });
        var slow = group.Spawn(ct => Task.Delay(TimeSpan.FromMilliseconds(200), ct), "slow");

        await group.DisposeAsync().AsTask().WaitAsync(AwaitLimit);

        Assert.True(slow.Completion.IsCompletedSuccessfully);
        Assert.False(group.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task ShutdownGracePeriod_AbandonedChildCompletesLater_ThrownExceptionUnchanged_ThrottleNotDisposed()
    {
        var unobserved = false;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args) => unobserved = true;

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            var group = TaskGroup.Open(new TaskGroupOptions
            {
                MaxConcurrency = 1,
                ShutdownGracePeriod = TimeSpan.FromMilliseconds(50),
            });
            var release = new TaskCompletionSource();
            var started = new TaskCompletionSource();
            var child = group.Spawn(async _ =>
            {
                started.SetResult();
                await release.Task;
            }, "abandoned");

            await started.Task.WaitAsync(AwaitLimit);
            group.Cancel();

            var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));

            // The abandoned child finishes after the scope has closed; it must release its slot without faulting.
            release.SetResult();
            await child.Completion.WaitAsync(AwaitLimit).ContinueWith(_ => { }, TaskScheduler.Default);

            Assert.True(child.Completion.IsCompletedSuccessfully);
            var failure = Assert.Single(exception.Failures);
            Assert.Equal("abandoned", failure.Name);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.False(unobserved);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [Theory]
    [InlineData("de-DE")]
    [InlineData("ar-SA")]
    public async Task Timeout_Message_FormatsConfiguredValueInvariantly_ForAnyCulture(string cultureName)
    {
        var previousCulture = CultureInfo.CurrentCulture;
        var previousUICulture = CultureInfo.CurrentUICulture;
        try
        {
            var culture = new CultureInfo(cultureName);
            CultureInfo.CurrentCulture = culture;
            CultureInfo.CurrentUICulture = culture;

            var group = TaskGroup.Open(new TaskGroupOptions { Timeout = TimeSpan.FromMilliseconds(50) });
            group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "blocked");

            var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(AwaitLimit));

            var failure = Assert.Single(exception.Failures);
            Assert.Equal("Task group exceeded its timeout of 00:00:00.0500000.", failure.Exception.Message);
        }
        finally
        {
            CultureInfo.CurrentCulture = previousCulture;
            CultureInfo.CurrentUICulture = previousUICulture;
        }
    }
}
