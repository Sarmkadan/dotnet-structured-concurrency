# dotnet-structured-concurrency

TaskGroup / nursery pattern for structured concurrency in .NET. Library only, no executable.

## Commands

```bash
dotnet build                    # Directory.Build.props: TreatWarningsAsErrors, so warnings fail the build
dotnet test
dotnet pack src/dotnet-structured-concurrency -c Release
```

Local SDK is .NET 10; target is `net9.0` (SDK downloads the targeting pack on first build).

## Layout

- `src/dotnet-structured-concurrency/` - library, assembly and namespace `StructuredConcurrency`
  - `ITaskGroup.cs` - scope contract (Spawn, Cancel, WaitAllAsync, DisposeAsync)
  - `IChildTask.cs` - handle for a spawned child, typed and untyped
  - `TaskGroup.cs` - the single implementation; `Open(...)` and `RunAsync(...)` factories
  - `TaskGroupOptions.cs` - FailurePolicy, MaxConcurrency, Timeout, ShutdownGracePeriod
  - `TaskGroupException.cs` - AggregateException subclass with per-child `ChildFailure` records
- `tests/dotnet-structured-concurrency.Tests/` - xUnit

## Design rules

- A child never outlives its group. `DisposeAsync` must await every child; no fire-and-forget escapes.
- Children receive `group.Token` and are expected to honour it. `ShutdownGracePeriod` is the only escape hatch.
- Own-cancellation `OperationCanceledException` is not a failure (see `IgnoreOwnCancellation`).
- First fault wins under `CancelSiblings`; everything is kept under `CollectAll`. Both surface as `TaskGroupException`.
- No `async void`, no `.Result`/`.Wait()` blocking, `ConfigureAwait(false)` inside the library.

## Conventions

- File-scoped namespaces, braces always, 4 spaces, `_camelCase` private fields (enforced via .editorconfig).
- XML docs on every public member (`GenerateDocumentationFile` is on, missing docs are errors).
- Tests: `MethodName_Scenario_Expectation`, one behaviour per test, no `Thread.Sleep`.
