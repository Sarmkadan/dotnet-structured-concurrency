# dotnet-structured-concurrency

TaskGroup and nursery pattern for safe structured concurrency in .NET.

Unstructured `Task.Run` calls leak: a child can outlive the method that started it, and a failure in one
child is silently lost while its siblings keep running. This library brings the nursery model (Trio,
Kotlin `coroutineScope`, Swift `TaskGroup`) to .NET: every child lives inside a scope, the scope cannot
exit until all children are done, and one failure cancels the rest and surfaces to the caller.

## Features

- `ITaskGroup` scope with `await using` lifetime - no orphaned tasks
- Fail-fast (`CancelSiblings`) or aggregate (`CollectAll`) failure policies
- Per-child cancellation and per-group cancellation, linked to an outer token
- Optional `MaxConcurrency` throttle and whole-scope `Timeout`
- Typed results via `Spawn<T>` and `IChildTask<T>`
- `ITaskGroupFactory` / `TaskGroupFactory` to share one set of default options through dependency injection
- `TaskGroupException` with per-child failure details and names for diagnostics
- Zero dependencies, `net9.0`

## Quick start

```csharp
using StructuredConcurrency;

await using var group = TaskGroup.Open(
    new TaskGroupOptions { MaxConcurrency = 4, Timeout = TimeSpan.FromSeconds(30) },
    ct: cancellationToken);

var users  = group.Spawn(ct => http.GetFromJsonAsync<User[]>("/users", ct), name: "users");
var orders = group.Spawn(ct => http.GetFromJsonAsync<Order[]>("/orders", ct), name: "orders");

group.Spawn(ct => WarmCacheAsync(ct)); // fire-and-forget, but still owned by the scope

var report = Build(await users.Result, await orders.Result);
// leaving the block awaits WarmCacheAsync too; if any child threw, a TaskGroupException is raised here
```

Or without managing the scope object:

```csharp
await TaskGroup.RunAsync(async g =>
{
    foreach (var url in urls)
    {
        g.Spawn(ct => DownloadAsync(url, ct), name: url);
    }
}, ct: cancellationToken);
```

## Options

`TaskGroupOptions` is an immutable set of `init` properties passed to `TaskGroup.Open` or `TaskGroup.RunAsync`.
`TaskGroupOptions.Default` is fail-fast, unbounded, without a timeout.

| Property | Type | Default | Meaning |
|----------|------|---------|---------|
| `FailurePolicy` | `FailurePolicy` | `CancelSiblings` | What happens when a child faults. `CancelSiblings`: the group is cancelled at the first failure and that failure is rethrown in a `TaskGroupException` at scope exit. `CollectAll`: siblings run to completion and every failure is collected into the `TaskGroupException`. |
| `MaxConcurrency` | `int?` | `null` (unbounded) | Maximum number of children running at once. Extra children wait for a slot and start as slots free up. |
| `Timeout` | `TimeSpan?` | `null` (no timeout) | Overall deadline for the scope. When it passes, the group is cancelled and disposal reports a `TimeoutException` inside a `TaskGroupException`. An outer cancellation is never reported as a timeout. Must be at most about 49.7 days (`uint.MaxValue - 1` ms). |
| `ShutdownGracePeriod` | `TimeSpan?` | `null` (wait indefinitely) | After cancellation, how long disposal waits for children that ignore their token. Children still running when it ends are abandoned and each is reported as a `TimeoutException`. Their work is not stopped. Must not be negative and at most about 49.7 days. |
| `IgnoreOwnCancellation` | `bool` | `true` | When `true`, an `OperationCanceledException` that a child throws in response to the group's own cancellation (or its own `Cancel()`) is not reported as a failure. When `false`, it is reported like any other fault. |

Throttled fan-out: download up to four files at a time and collect the results in input order.

```csharp
using StructuredConcurrency;

static async Task<byte[][]> DownloadAllAsync(
    HttpClient http, IReadOnlyList<string> urls, CancellationToken ct)
{
    await using var group = TaskGroup.Open(
        new TaskGroupOptions { MaxConcurrency = 4 },
        ct: ct);

    var children = urls
        .Select(url => group.Spawn(token => http.GetByteArrayAsync(url, token), name: url))
        .ToList();

    // Leaving the using block awaits every child; the results are already available here.
    return await Task.WhenAll(children.Select(c => c.Result));
}
```

Batch job with `CollectAll`: every job runs even when some fail, and each failure is logged once the batch ends.

```csharp
using StructuredConcurrency;

static async Task RunBatchAsync(IEnumerable<string> jobs, CancellationToken ct)
{
    var options = new TaskGroupOptions { FailurePolicy = FailurePolicy.CollectAll };

    try
    {
        await TaskGroup.RunAsync(group =>
        {
            foreach (var job in jobs)
            {
                group.Spawn(token => ProcessAsync(job, token), name: job);
            }

            return Task.CompletedTask;
        }, options, ct);
    }
    catch (TaskGroupException ex)
    {
        foreach (var failure in ex.Failures)
        {
            Console.Error.WriteLine($"{failure.Name ?? "(unnamed)"}: {failure.Exception.Message}");
        }
    }
}
```

## Error handling

A child that throws is recorded by its group. The failure surfaces when the scope exits: leaving an
`await using` block or the `TaskGroup.RunAsync` call throws a `TaskGroupException`.
While the scope is closing, a child that is still running may spawn more children, and they are awaited too; `Spawn` throws `ObjectDisposedException` only after the last child has finished.

- `TaskGroupException` derives from `AggregateException`. Its `Failures` property is an
  `IReadOnlyList<ChildFailure>` in the order the failures were observed. Each `ChildFailure` has a `Name`
  (the `name` passed to `Spawn`, or `null`) and an `Exception`. `InnerExceptions` holds the same exceptions.
- `FailurePolicy.CancelSiblings` (default): the first child fault cancels the group and is the only child
  failure reported. Later faults from siblings are not recorded.
- `FailurePolicy.CollectAll`: siblings run to completion and every failure is reported.
- `OperationCanceledException` that a child throws in response to its own cancellation (the group token,
  `ITaskGroup.Cancel()`, the outer token, or `IChildTask.Cancel()`) is not a failure while
  `IgnoreOwnCancellation` is `true` (the default). Set it to `false` to report it like any other fault.
  An `OperationCanceledException` for some other token is still a failure.
- A `Timeout` is added at scope exit as a `TimeoutException` entry with `Name == null`. A child abandoned after
  `ShutdownGracePeriod` is reported as a `TimeoutException` with its own name. A timed-out group under
  `CancelSiblings` can therefore report two entries: the child fault and the timeout.

Handle the exception at the scope boundary and switch on the failure:

```csharp
using System.Net.Http;
using StructuredConcurrency;

static async Task RefreshAsync(HttpClient http, CancellationToken ct)
{
    try
    {
        await using var group = TaskGroup.Open(ct: ct);

        group.Spawn(token => http.GetStringAsync("/users", token), name: "users");
        group.Spawn(token => http.GetStringAsync("/orders", token), name: "orders");
    }
    catch (TaskGroupException ex)
    {
        var failure = ex.Failures[0];

        switch (failure.Exception)
        {
            case HttpRequestException httpError:
                Console.Error.WriteLine($"{failure.Name}: request failed ({httpError.StatusCode})");
                break;
            case TimeoutException:
                Console.Error.WriteLine("scope timed out");
                break;
            default:
                throw;
        }
    }
}
```

`IChildTask<T>.Result` lets you await one child before the scope closes. Awaiting it throws that child's own
exception, not a `TaskGroupException`. The failure is still reported when the scope exits.

```csharp
using StructuredConcurrency;

static async Task<string> FetchPageAsync(HttpClient http, CancellationToken ct)
{
    await using var group = TaskGroup.Open(ct: ct);

    var summary = group.Spawn(token => http.GetStringAsync("/summary", token), name: "summary");
    var details = group.Spawn(token => http.GetStringAsync("/details", token), name: "details");

    // Resumes as soon as "summary" finishes, even while "details" is still running.
    var head = await summary.Result;

    // If "summary" had faulted, the await above threw HttpRequestException. Leaving this method still raises
    // a TaskGroupException from DisposeAsync, which replaces the in-flight exception and lists "summary".
    return head + await details.Result;
}
```

Cancel one child with `IChildTask.Cancel()`, or the whole group with `ITaskGroup.Cancel()`:

```csharp
using StructuredConcurrency;

static async Task RunDashboardAsync(HttpClient http, CancellationToken ct)
{
    await using var group = TaskGroup.Open(ct: ct);

    IChildTask prefetch = group.Spawn(token => http.GetStringAsync("/prefetch", token), name: "prefetch");
    IChildTask feed = group.Spawn(token => PollFeedAsync(http, token), name: "feed");

    await Task.Delay(TimeSpan.FromSeconds(5), ct);

    // Cancels "prefetch" only. "feed" keeps running, and the cancelled child is not reported as a failure.
    prefetch.Cancel();

    await Task.Delay(TimeSpan.FromSeconds(30), ct);

    // Cancels every child through group.Token. Leaving the block still waits for "feed" to observe it.
    group.Cancel();
}

static async Task PollFeedAsync(HttpClient http, CancellationToken ct)
{
    while (true)
    {
        await http.GetStringAsync("/feed", ct);
        await Task.Delay(TimeSpan.FromSeconds(1), ct);
    }
}
```

## Dependency injection

`TaskGroupFactory` holds one preconfigured `TaskGroupOptions` and applies it to every group it opens, so
call sites do not pass options around. Register it once and inject `ITaskGroupFactory` where a scope is needed:

```csharp
using Microsoft.Extensions.DependencyInjection;
using StructuredConcurrency;

services.AddSingleton<ITaskGroupFactory>(new TaskGroupFactory(new TaskGroupOptions { MaxConcurrency = 8 }));
```

```csharp
public sealed class ReportService(ITaskGroupFactory groups)
{
    public Task BuildAsync(IEnumerable<string> sources, CancellationToken ct) =>
        groups.RunAsync(group =>
        {
            foreach (var source in sources)
            {
                group.Spawn(token => LoadAsync(source, token), name: source);
            }

            return Task.CompletedTask;
        }, ct);
}
```

`ITaskGroupFactory` offers `Open(ct)` for a scope you dispose yourself, and `RunAsync(body, ct)` for a scope that
closes after the body. Both behave like their `TaskGroup` counterparts, using the factory's options.

The library itself does not reference any `Microsoft.Extensions.*` package. The `services` above is the
`IServiceCollection` from your application's own container, and the factory is a plain class that any container
can register.

## Comparison

`Task.WhenAll` waits for the tasks it is given, but it does not own them. The differences that matter for
error handling:

| Concern | `Task.WhenAll` | `TaskGroup` |
|---------|----------------|-------------|
| A child fails | Siblings keep running; nothing cancels them | `CancelSiblings` cancels the group at the first fault; `CollectAll` lets siblings finish |
| Leaked siblings | Tasks started outside `WhenAll` (for example fire-and-forget `Task.Run`) can outlive the method | Every child is awaited when the scope exits; none outlive it |
| Lost exceptions | `await` rethrows one exception; the rest are visible only through the combined task's `Exception` and are easy to drop | Every reported failure is in `Failures`, with the child's `Name` |
| Concurrency limit | None; needs a hand-written `SemaphoreSlim` | `TaskGroupOptions.MaxConcurrency` |
| Scope deadline | None; needs a separate `CancellationTokenSource` | `TaskGroupOptions.Timeout`, reported as `TimeoutException` |
| Cancel one child | Needs a dedicated `CancellationTokenSource` per task | `IChildTask.Cancel()` |

## Installation

```bash
dotnet add package dotnet-structured-concurrency
```

## Status

Feature-complete: the public API described above is fully implemented.

## License

MIT - see [LICENSE](LICENSE).
