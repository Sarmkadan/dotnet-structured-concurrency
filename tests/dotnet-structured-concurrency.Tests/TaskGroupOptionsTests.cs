using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TaskGroupOptionsTests
{
    [Fact]
    public void Validate_DefaultOptions_Passes()
    {
        var validated = TaskGroupOptions.Default.Validate();

        Assert.Same(TaskGroupOptions.Default, validated);
    }

    [Fact]
    public void Validate_ZeroMaxConcurrency_Throws()
    {
        var options = new TaskGroupOptions { MaxConcurrency = 0 };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());

        Assert.Equal(nameof(TaskGroupOptions.MaxConcurrency), exception.ParamName);
    }

    [Fact]
    public void Validate_NegativeTimeout_Throws()
    {
        var options = new TaskGroupOptions { Timeout = TimeSpan.FromSeconds(-1) };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());

        Assert.Equal(nameof(TaskGroupOptions.Timeout), exception.ParamName);
    }

    [Fact]
    public void Validate_NegativeGracePeriod_Throws()
    {
        var options = new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.FromSeconds(-1) };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());

        Assert.Equal(nameof(TaskGroupOptions.ShutdownGracePeriod), exception.ParamName);
    }

    [Fact]
    public void Validate_InfiniteTimeout_NormalisesToNull()
    {
        var options = new TaskGroupOptions { Timeout = Timeout.InfiniteTimeSpan, MaxConcurrency = 3 };

        var validated = options.Validate();

        Assert.NotSame(options, validated);
        Assert.Null(validated.Timeout);
        Assert.Equal(3, validated.MaxConcurrency);
    }

    [Fact]
    public void Validate_UndefinedFailurePolicy_Throws()
    {
        var options = new TaskGroupOptions { FailurePolicy = (FailurePolicy)99 };

        var exception = Assert.Throws<ArgumentException>(() => options.Validate());

        Assert.Equal(nameof(TaskGroupOptions.FailurePolicy), exception.ParamName);
    }

    [Fact]
    public void Open_InvalidOptions_ThrowsBeforeReturningGroup()
    {
        var options = new TaskGroupOptions { MaxConcurrency = 0 };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => TaskGroup.Open(options));

        Assert.Equal(nameof(TaskGroupOptions.MaxConcurrency), exception.ParamName);
    }

    [Fact]
    public void Validate_TimeoutAboveMaximum_Throws()
    {
        var options = new TaskGroupOptions { Timeout = TimeSpan.FromDays(60) };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());

        Assert.Equal(nameof(TaskGroupOptions.Timeout), exception.ParamName);
    }

    [Fact]
    public void Validate_GracePeriodAboveMaximum_Throws()
    {
        var options = new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.FromDays(60) };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());

        Assert.Equal(nameof(TaskGroupOptions.ShutdownGracePeriod), exception.ParamName);
    }

    [Fact]
    public void Validate_TimeoutAtMaximum_Passes()
    {
        var options = new TaskGroupOptions { Timeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1) };

        var validated = options.Validate();

        Assert.Same(options, validated);
    }

    [Fact]
    public void Factory_GracePeriodAboveMaximum_ThrowsAtConstruction()
    {
        var defaults = new TaskGroupOptions { ShutdownGracePeriod = TimeSpan.FromDays(60) };

        var exception = Assert.Throws<ArgumentOutOfRangeException>(() => new TaskGroupFactory(defaults));

        Assert.Equal(nameof(TaskGroupOptions.ShutdownGracePeriod), exception.ParamName);
    }
}
