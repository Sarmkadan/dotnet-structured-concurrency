using System.Collections.Concurrent;
using System.Diagnostics;
using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class StressInvariantTests
{
    private const int SeedCount = 50;
    private const int MaxChildren = 64;
    private static readonly TimeSpan RunBudget = TimeSpan.FromSeconds(10);

    public static IEnumerable<object[]> Seeds()
    {
        for (var seed = 1; seed <= SeedCount; seed++)
        {
            yield return new object[] { seed };
        }
    }

    [Theory]
    [MemberData(nameof(Seeds))]
    [Trait("Category", "Stress")]
    public async Task RandomSchedule_HoldsCoreInvariants(int seed)
    {
        // Every choice of the plan is drawn here on the test thread, so a seed always yields the same plan.
        // Thread interleavings are not reproducible; a failing seed reproduces the plan, not the exact schedule.
        var rng = new Random(seed);
        var policy = rng.Next(2) == 0 ? FailurePolicy.CancelSiblings : FailurePolicy.CollectAll;
        int? maxConcurrency = rng.Next(2) == 0 ? null : rng.Next(1, 9);
        var ignoreOwnCancellation = rng.Next(2) == 0;
        var cancelGroup = rng.Next(2) == 0;
        var cancelAfterMs = rng.Next(0, 6);
        var children = Enumerable.Range(0, rng.Next(1, MaxChildren + 1))
            .Select(_ => ChildPlan.Draw(rng))
            .ToArray();

        var options = new TaskGroupOptions
        {
            FailurePolicy = policy,
            MaxConcurrency = maxConcurrency,
            IgnoreOwnCancellation = ignoreOwnCancellation,
        };

        var run = new RunState();
        var stopwatch = Stopwatch.StartNew();
        var group = TaskGroup.Open(options);

        for (var i = 0; i < children.Length; i++)
        {
            // Copies keep each closure bound to its own iteration; the for-loop variable itself is shared.
            var index = i;
            var plan = children[index];
            var self = new TaskCompletionSource<IChildTask>(TaskCreationOptions.RunContinuationsAsynchronously);
            var child = group.Spawn(
                Tracked(run, ct => RunChildAsync(group, run, plan, index, self.Task, ct)),
                $"child-{index}");
            self.SetResult(child);
        }

        if (cancelGroup)
        {
            await Task.Delay(cancelAfterMs);
            group.Cancel();
        }

        var disposal = group.DisposeAsync().AsTask();
        var finished = await Task.WhenAny(disposal, Task.Delay(RunBudget));
        Check(finished == disposal, seed, $"DisposeAsync did not return within {RunBudget.TotalSeconds}s");

        IReadOnlyList<ChildFailure> failures = Array.Empty<ChildFailure>();
        Exception? unexpected = null;
        try
        {
            await disposal;
        }
        catch (TaskGroupException exception)
        {
            failures = exception.Failures;
        }
        catch (Exception exception)
        {
            unexpected = exception;
        }

        Check(unexpected is null, seed, $"DisposeAsync threw {unexpected?.GetType().Name}: {unexpected?.Message}");

        // (1) No child delegate outlives the scope.
        Check(
            run.Finished == run.Started,
            seed,
            $"{run.Started - run.Finished} of {run.Started} started child delegate(s) had not finished when DisposeAsync returned");

        // (2) The concurrency limit is never exceeded.
        if (maxConcurrency is { } limit)
        {
            Check(run.MaxRunning <= limit, seed, $"observed {run.MaxRunning} simultaneous delegates with MaxConcurrency {limit}");
        }

        Check(
            failures.All(f => f.Exception is InvalidOperationException or OperationCanceledException),
            seed,
            "a failure carried an exception type other than InvalidOperationException or OperationCanceledException");

        // (3) Fail-fast keeps only the first real failure.
        if (policy == FailurePolicy.CancelSiblings)
        {
            Check(failures.Count <= 1, seed, $"CancelSiblings recorded {failures.Count} failures");
        }

        // (4) Without a group cancel, CollectAll keeps exactly the thrown faults. Own-cancellation shows up as a
        // failure only when IgnoreOwnCancellation is false.
        if (policy == FailurePolicy.CollectAll && !cancelGroup)
        {
            var recorded = failures
                .Select(f => f.Exception)
                .OfType<InvalidOperationException>()
                .ToHashSet(ReferenceEqualityComparer.Instance);
            var thrown = run.Thrown.ToHashSet(ReferenceEqualityComparer.Instance);
            Check(
                recorded.SetEquals(thrown),
                seed,
                $"recorded {recorded.Count} InvalidOperationException failure(s) but {thrown.Count} were thrown");

            var otherFailures = failures.Count(f => f.Exception is not InvalidOperationException);
            Check(
                !ignoreOwnCancellation || otherFailures == 0,
                seed,
                $"IgnoreOwnCancellation is set but {otherFailures} own-cancellation failure(s) were recorded");
        }

        // (5) Every child has left the scope.
        Check(group.ActiveCount == 0, seed, $"ActiveCount was {group.ActiveCount} after DisposeAsync");

        // (6) The whole run finishes within the budget.
        Check(stopwatch.Elapsed < RunBudget, seed, $"run took {stopwatch.Elapsed.TotalSeconds:F1}s");
    }

    private static void Check(bool condition, int seed, string message)
    {
        Assert.True(condition, $"Seed {seed}: {message}");
    }

    private static Func<CancellationToken, Task> Tracked(RunState run, Func<CancellationToken, Task> body) => async ct =>
    {
        Interlocked.Increment(ref run.Started);
        var running = Interlocked.Increment(ref run.Running);
        lock (run.Sync)
        {
            run.MaxRunning = Math.Max(run.MaxRunning, running);
        }

        try
        {
            await body(ct).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref run.Running);
            Interlocked.Increment(ref run.Finished);
        }
    };

    private static async Task RunChildAsync(
        TaskGroup group,
        RunState run,
        ChildPlan plan,
        int index,
        Task<IChildTask> self,
        CancellationToken ct)
    {
        switch (plan.Kind)
        {
            case ChildKind.Complete:
                await Task.Delay(plan.DelayMs, ct).ConfigureAwait(false);
                break;

            case ChildKind.Fault:
                await Task.Delay(plan.DelayMs).ConfigureAwait(false);
                var fault = new InvalidOperationException($"fault-{index}");
                run.Thrown.Add(fault);
                throw fault;

            case ChildKind.Cancelled:
                await Task.Delay(plan.DelayMs).ConfigureAwait(false);
                ct.ThrowIfCancellationRequested();
                break;

            case ChildKind.SpawnGrandchildren:
                foreach (var grandchildDelayMs in plan.GrandchildDelaysMs)
                {
                    group.Spawn(Tracked(run, gct => Task.Delay(grandchildDelayMs, gct)));
                }

                await Task.Delay(plan.DelayMs, ct).ConfigureAwait(false);
                break;

            case ChildKind.SelfCancel:
                await Task.Delay(plan.DelayMs).ConfigureAwait(false);
                (await self.ConfigureAwait(false)).Cancel();

                // Released by the child's own cancellation, which is an own-cancellation OperationCanceledException.
                await Task.Delay(Timeout.Infinite, ct).ConfigureAwait(false);
                break;
        }
    }

    private enum ChildKind
    {
        Complete,
        Fault,
        Cancelled,
        SpawnGrandchildren,
        SelfCancel,
    }

    private sealed record ChildPlan(ChildKind Kind, int DelayMs, int[] GrandchildDelaysMs)
    {
        public static ChildPlan Draw(Random rng)
        {
            var kind = (ChildKind)rng.Next(Enum.GetValues<ChildKind>().Length);
            var delayMs = rng.Next(0, 6);
            var grandchildCount = kind == ChildKind.SpawnGrandchildren ? rng.Next(0, 4) : 0;
            var grandchildDelays = Enumerable.Range(0, grandchildCount).Select(_ => rng.Next(0, 6)).ToArray();
            return new ChildPlan(kind, delayMs, grandchildDelays);
        }
    }

    private sealed class RunState
    {
        public readonly object Sync = new();
        public int Started;
        public int Finished;
        public int Running;
        public int MaxRunning;
        public readonly ConcurrentBag<InvalidOperationException> Thrown = new();
    }
}
