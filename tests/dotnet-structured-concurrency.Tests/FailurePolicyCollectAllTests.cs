using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class FailurePolicyCollectAllTests
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task CollectAll_TokenStaysLive_AfterChildThrows()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll });
        var token = group.Token;
        var release = new TaskCompletionSource();
        var siblingSawCancellation = false;

        var sibling = group.Spawn(async ct =>
        {
            await release.Task;
            siblingSawCancellation = ct.IsCancellationRequested;
        }, "sibling");
        var thrower = group.Spawn(_ => Task.FromException(new InvalidOperationException("boom")), "bad");

        await Assert.ThrowsAsync<InvalidOperationException>(() => thrower.Completion).WaitAsync(WaitLimit);

        release.SetResult();
        await sibling.Completion.WaitAsync(WaitLimit);

        Assert.False(token.IsCancellationRequested);
        Assert.False(group.Token.IsCancellationRequested);
        Assert.False(siblingSawCancellation);

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(WaitLimit);

        // Disposal awaits every child and records each failure before it returns, so a cancellation caused by
        // the fault would already be visible here.
        Assert.False(token.IsCancellationRequested);
        Assert.Equal(new[] { "bad" }, ex.Failures.Select(f => f.Name));
    }

    [Fact]
    public async Task CollectAll_SuccessfulSiblingsRunToCompletion()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll });
        var release = new TaskCompletionSource();
        var reachedEnd = false;

        var slow = group.Spawn(async _ =>
        {
            await release.Task;
            reachedEnd = true;
            return 42;
        }, "slow");
        var thrower = group.Spawn(_ => Task.FromException(new InvalidOperationException("boom")), "bad");

        await Assert.ThrowsAsync<InvalidOperationException>(() => thrower.Completion).WaitAsync(WaitLimit);

        // The slow sibling is still running when the fault happens; it must not be cancelled.
        release.SetResult();

        Assert.Equal(42, await slow.Result.WaitAsync(WaitLimit));
        Assert.True(reachedEnd);
        Assert.True(slow.Result.IsCompletedSuccessfully);

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(WaitLimit);

        var failure = Assert.Single(ex.Failures);
        Assert.Equal("bad", failure.Name);
    }

    [Fact]
    public async Task CollectAll_AllFailuresAggregated_InObservationOrder()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll });
        var gateFirst = new TaskCompletionSource();
        var gateSecond = new TaskCompletionSource();
        var gateThird = new TaskCompletionSource();

        var first = group.Spawn(async _ =>
        {
            await gateFirst.Task;
            throw new InvalidOperationException("first");
        }, "first");
        var second = group.Spawn(async _ =>
        {
            await gateSecond.Task;
            throw new IOException("second");
        }, "second");
        var third = group.Spawn(async _ =>
        {
            await gateThird.Task;
            throw new ArgumentException("third");
        }, "third");

        // Each child is released only after the previous one has faulted, which fixes the observation order.
        gateFirst.SetResult();
        await Assert.ThrowsAsync<InvalidOperationException>(() => first.Completion).WaitAsync(WaitLimit);

        gateSecond.SetResult();
        await Assert.ThrowsAsync<IOException>(() => second.Completion).WaitAsync(WaitLimit);

        gateThird.SetResult();
        await Assert.ThrowsAsync<ArgumentException>(() => third.Completion).WaitAsync(WaitLimit);

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(WaitLimit);

        Assert.Equal(new[] { "first", "second", "third" }, ex.Failures.Select(f => f.Name));
        Assert.Equal(3, ex.InnerExceptions.Count);
    }

    [Fact]
    public async Task CollectAll_ChildFailureException_IsUnwrapped_NotAggregateException()
    {
        var group = TaskGroup.Open(new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll });
        var thrown = new InvalidOperationException("boom");
        group.Spawn(_ => throw thrown, "bad");

        var ex = await Assert.ThrowsAsync<TaskGroupException>(() => group.DisposeAsync().AsTask()).WaitAsync(WaitLimit);

        var failure = Assert.Single(ex.Failures);
        Assert.Same(thrown, failure.Exception);
        Assert.IsNotType<AggregateException>(failure.Exception);
    }
}
