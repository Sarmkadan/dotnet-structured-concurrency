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

## Installation

```bash
dotnet add package dotnet-structured-concurrency
```

## Status

Early scaffold: public API is defined, implementation is in progress.

## License

MIT - see [LICENSE](LICENSE).
