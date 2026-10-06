# Development workflow

Keep `main` runnable. Start a branch for a coherent phase or fix:

```sh
git switch main
git pull --ff-only
git switch -c phase/02-expiration
```

Commit completed pieces with messages that explain the change, for example:

```text
feat: expire keys on read and during background cleanup
test: cover expired keys during concurrent writes
docs: explain expiration and clock handling
```

Before merging, format the code, run `go vet ./...` and `go test -race ./...`, and update the README and learning notes. Push the branch and open a pull request with a short description and the validation results. Merge with a merge commit so phase boundaries stay visible. Delete the feature branch after merging.

Use the configured Git author identity and actual commit timestamps. Keep commits focused; document what works, what is measured, and what remains to build.
