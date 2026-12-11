using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TaskGroupFactoryTests
{
    [Fact]
    public async Task Factory_Open_UsesDefaultOptions()
    {
        // MaxConcurrency = 1 is only in the factory's defaults; Open is called without any options.
        ITaskGroupFactory factory = new TaskGroupFactory(new TaskGroupOptions { MaxConcurrency = 1 });
        var gate = new TaskCompletionSource();
        var anyEntered = new TaskCompletionSource();
        var running = 0;
        var maxRunning = 0;
        var maxLock = new object();

        await using var group = factory.Open();

        group.Spawn(async ct =>
        {
            TrackEntry(ref running, ref maxRunning, maxLock);
            anyEntered.TrySetResult();
            await gate.Task.WaitAsync(ct);
            Interlocked.Decrement(ref running);
        }, "first");
        group.Spawn(async ct =>
        {
            TrackEntry(ref running, ref maxRunning, maxLock);
            anyEntered.TrySetResult();
            await gate.Task.WaitAsync(ct);
            Interlocked.Decrement(ref running);
        }, "second");

        try
        {
            // Either child may win the single slot; the other is queued. Both count as active but only one may run.
            await anyEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(2, group.ActiveCount);
        }
        finally
        {
            gate.TrySetResult();
        }

        await group.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        int observedMax;
        lock (maxLock)
        {
            observedMax = maxRunning;
        }

        Assert.Equal(1, observedMax);
    }

    [Fact]
    public void Factory_NullDefaults_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => new TaskGroupFactory(null!));
    }

    [Fact]
    public void Factory_InvalidDefaults_ThrowsAtConstruction()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new TaskGroupFactory(new TaskGroupOptions { MaxConcurrency = 0 }));
    }

    private static void TrackEntry(ref int running, ref int maxRunning, object maxLock)
    {
        var now = Interlocked.Increment(ref running);
        lock (maxLock)
        {
            maxRunning = Math.Max(maxRunning, now);
        }
    }
}
