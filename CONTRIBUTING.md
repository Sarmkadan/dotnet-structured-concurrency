# Contributing

## Build and test

```bash
dotnet build
dotnet test
```

Warnings are errors. Missing XML docs on public members fail the build.

## Pull requests

1. Branch from `main`, one topic per branch.
2. Add or update tests for every behaviour change; no `Thread.Sleep` in tests.
3. Keep the structured-concurrency invariant: a child must never outlive its group.
4. Run `dotnet format` before committing; `.editorconfig` is the source of truth for style.
5. Commit messages follow Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `refactor:`).
6. Describe the motivation and the observable behaviour change in the PR body.
