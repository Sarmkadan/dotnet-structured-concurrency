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
| `Timeout` | `TimeSpan?` | `null` (no timeout) | Overall deadline for the scope. When it passes, the group is cancelled and disposal reports a `TimeoutException` inside a `TaskGroupException`. An outer cancellation is never reported as a timeout. |
| `ShutdownGracePeriod` | `TimeSpan?` | `null` (wait indefinitely) | After cancellation, how long disposal waits for children that ignore their token. Children still running when it ends are abandoned and each is reported as a `TimeoutException`. Their work is not stopped. |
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

## Installation

```bash
dotnet add package dotnet-structured-concurrency
```

## Status

Feature-complete: the public API described above is fully implemented.

## License

MIT - see [LICENSE](LICENSE).
