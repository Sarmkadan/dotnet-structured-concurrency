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
    public void Spawn_NotYetImplemented()
    {
        var group = TaskGroup.Open();
        Assert.Throws<NotImplementedException>(() => group.Spawn(_ => Task.CompletedTask));
    }
}
