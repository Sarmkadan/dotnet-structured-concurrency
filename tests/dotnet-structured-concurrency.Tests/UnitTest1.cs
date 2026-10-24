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
    public async Task Spawn_RunsWorkAndCompletes()
    {
        var group = TaskGroup.Open();
        var ran = false;

        var child = group.Spawn(_ =>
        {
            ran = true;
            return Task.CompletedTask;
        });

        await child.Completion;

        Assert.True(ran);
        Assert.True(child.IsCompleted);
    }

    [Fact]
    public async Task SpawnT_ReturnsValue_ViaResult()
    {
        var group = TaskGroup.Open();

        var child = group.Spawn(_ => Task.FromResult(42));

        Assert.Equal(42, await child.Result);
    }
}
