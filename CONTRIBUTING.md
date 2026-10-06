# Development workflow

Keep `main` runnable. Start a branch for a coherent phase or fix:

```sh
git switch main
git pull --ff-only
git switch -c phase/03-expiration
```

Commit completed pieces with messages that explain the change, for example:

```text
feat: expire keys on read and during background cleanup
test: cover expired keys during concurrent writes
docs: explain expiration and clock handling
```

Before merging, format the code, run `go vet ./...` and `go test -race ./...`, and update the README and learning notes. Push completed commits as checkpoints and open a pull request with a short description and the validation results. Merge with a merge commit so phase boundaries stay visible.

Keep completed phase branches on the remote as snapshots of the work that landed. Start later work from the latest `main`, rather than continuing an old phase branch. Small fix branches can also remain available for inspection.

After a completed milestone merges and checks pass, create an annotated version tag on its merge commit and push that tag. Tags mark runnable checkpoints; they do not imply production readiness. Never move an existing version tag to a different commit.

```sh
git switch main
git pull --ff-only
git tag -a v0.2.0 -m "Add key expiration and bounded cleanup"
git push origin v0.2.0
```

Use a minor version for a new feature phase and a patch version for packaging or fixes. Push named tags deliberately rather than publishing every local tag.

Use the configured Git author identity and actual commit timestamps. Keep commits focused; document what works, what is measured, and what remains to build.
