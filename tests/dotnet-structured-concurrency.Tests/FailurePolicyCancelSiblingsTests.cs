using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class FailurePolicyCancelSiblingsTests
{
    [Fact]
    public async Task CancelSiblings_SiblingTokenIsCancelled_AfterOneChildThrows()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CancelSiblings });
        var sibling = group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "sibling");
        group.Spawn(_ => throw new InvalidOperationException("boom"), "bad");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => sibling.Completion.WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.True(sibling.Completion.IsCanceled);
        Assert.True(group.Token.IsCancellationRequested);

        // Disposal reports the fault; the sibling's cancellation is not one of the reported failures.
        await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task CancelSiblings_DisposeThrowsTaskGroupException_WithSingleFailure()
    {
        var group = TaskGroup.Open();
        group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "sibling");
        group.Spawn(_ => throw new InvalidOperationException("boom"), "bad");

        var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)));

        var failure = Assert.Single(exception.Failures);
        Assert.Equal("bad", failure.Name);
        Assert.IsType<InvalidOperationException>(failure.Exception);
    }

    [Fact]
    public async Task CancelSiblings_CancelledSiblings_AreNotReportedAsFailures()
    {
        var group = TaskGroup.Open();
        var siblings = new[]
        {
            group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "first"),
            group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "second"),
        };
        group.Spawn(_ => throw new InvalidOperationException("boom"), "bad");

        var exception = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.All(siblings, sibling => Assert.True(sibling.Completion.IsCanceled));
        Assert.Equal(new[] { "bad" }, exception.Failures.Select(f => f.Name));
    }

    [Fact]
    public async Task CancelSiblings_RunAsync_PropagatesSameException()
    {
        var thrown = new InvalidOperationException("boom");

        var exception = await Assert.ThrowsAsync<TaskGroupException>(() => TaskGroup.RunAsync(group =>
        {
            group.Spawn(async ct => await Task.Delay(Timeout.Infinite, ct), "sibling");
            group.Spawn(_ => throw thrown, "bad");
            return Task.CompletedTask;
        }).WaitAsync(TimeSpan.FromSeconds(10)));

        var failure = Assert.Single(exception.Failures);
        Assert.Equal("bad", failure.Name);
        Assert.Same(thrown, failure.Exception);
    }
}
