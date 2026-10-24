using StructuredConcurrency;

namespace StructuredConcurrency.Tests;

public class TaskGroupExceptionTests
{
    [Fact]
    public void Ctor_ExposesFailures_InGivenOrder()
    {
        var first = new ChildFailure("alpha", new InvalidOperationException("one"));
        var second = new ChildFailure("beta", new ArgumentException("two"));
        var third = new ChildFailure(null, new TimeoutException("three"));

        var exception = new TaskGroupException(new[] { first, second, third });

        Assert.Equal(new[] { first, second, third }, exception.Failures);
    }

    [Fact]
    public void Ctor_InnerExceptions_MatchFailureExceptions()
    {
        var failures = new[]
        {
            new ChildFailure("alpha", new InvalidOperationException("one")),
            new ChildFailure("beta", new ArgumentException("two")),
        };

        var exception = new TaskGroupException(failures);

        Assert.Equal(2, exception.InnerExceptions.Count);
        Assert.Same(failures[0].Exception, exception.InnerExceptions[0]);
        Assert.Same(failures[1].Exception, exception.InnerExceptions[1]);
    }

    [Fact]
    public void Ctor_MessageMentionsChildTasks()
    {
        var exception = new TaskGroupException(new[]
        {
            new ChildFailure("alpha", new InvalidOperationException("one")),
        });

        Assert.Contains("child tasks", exception.Message);
    }

    [Fact]
    public void ChildFailure_RecordEquality_ByNameAndException()
    {
        var exception = new InvalidOperationException("boom");

        Assert.Equal(new ChildFailure("alpha", exception), new ChildFailure("alpha", exception));
        Assert.NotEqual(new ChildFailure("alpha", exception), new ChildFailure("beta", exception));
        Assert.NotEqual(new ChildFailure("alpha", exception), new ChildFailure("alpha", new InvalidOperationException("boom")));
    }

    [Fact]
    public void Failures_AreReadOnly_NotAffectedByMutatingSourceList()
    {
        var source = new List<ChildFailure>
        {
            new ChildFailure("alpha", new InvalidOperationException("one")),
        };
        var exception = new TaskGroupException(source);

        source.Add(new ChildFailure("beta", new ArgumentException("two")));

        Assert.Single(exception.Failures);
        Assert.Single(exception.InnerExceptions);
    }

    [Fact]
    public void Ctor_NullFailures_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => new TaskGroupException(null!));
    }

    [Fact]
    public void Ctor_EmptyFailures_Throws()
    {
        Assert.Throws<ArgumentException>(() => new TaskGroupException(Array.Empty<ChildFailure>()));
    }

    [Fact]
    public void Ctor_NullElement_Throws()
    {
        var failures = new ChildFailure?[]
        {
            new ChildFailure("alpha", new InvalidOperationException("one")),
            null,
        };

        Assert.Throws<ArgumentException>(() => new TaskGroupException(failures!));
    }

    [Fact]
    public void ChildFailure_NullException_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => new ChildFailure("alpha", null!));
    }

    [Fact]
    public void Ctor_ElementWithNullException_Throws()
    {
        var broken = new ChildFailure("alpha", new InvalidOperationException("one")) with { Exception = null! };

        Assert.Throws<ArgumentException>(() => new TaskGroupException(new[] { broken }));
    }
}
