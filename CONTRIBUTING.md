# Contributing

Thanks for considering a change to raftkv. This document covers the local
workflow and the bar a pull request needs to clear.

## Development setup

Requires Go 1.23 or newer.

```bash
git clone https://github.com/swe-kristian/raftkv.git
cd raftkv
make build
make test
```

`make build` writes `bin/raftkv`, `bin/raftkv-bench`, and `bin/chaos`. The
binaries are git-ignored.

## Before opening a pull request

```bash
gofmt -l .
go vet ./...
go test ./... -race -count=1
go run ./cmd/chaos --scenario all --ops 16 --clients 2 --duration 15s
```

All four must pass. If you change the Raft log format, the RESP parser, or the
WAL, add a test that fails without your change. If you change performance,
include a before-and-after benchmark from `scripts/bench.sh` on the same
machine.

## Commit style

Use Conventional Commits:

- `feat: add ...`
- `fix: ...`
- `docs: ...`
- `test: ...`
- `refactor: ...`
- `perf: ...`

Keep the subject under 72 characters. Explain why in the body when the reason
is not obvious from the diff.

## Pull request checklist

- [ ] The change has a test or a benchmark that proves it.
- [ ] `go test ./... -race` is clean.
- [ ] `go vet ./...` and `gofmt -l .` are clean.
- [ ] The README, API, and operations docs are updated when behavior changes.
- [ ] New dependencies are listed in `THIRD_PARTY.md` with version and license.
- [ ] No emoji, no decorative banner comments, and no comments that restate the
      next line.
- [ ] The commit history is readable; squash fixup commits before review.

## Code review

Reviewers look for correctness first, then clarity, then performance. A change
that adds a new Raft message needs a wire-format note. A change that adds a new
RESP command needs a table row in `docs/API.md`. A change that affects
durability needs a recovery test.

## Reporting security issues

Do not open a public issue for a vulnerability. See `SECURITY.md`.

## License

By contributing, you agree that your contribution is licensed under the
Apache-2.0 license in `LICENSE`.
