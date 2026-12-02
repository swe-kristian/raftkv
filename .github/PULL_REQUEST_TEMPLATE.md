## What changed

Describe the change in a few sentences. Explain why it is needed.

## How it was tested

- [ ] `go test ./... -race`
- [ ] `go vet ./...`
- [ ] `gofmt -l cmd internal` is empty
- [ ] Chaos scenarios pass when the change touches raft, transport, or the server

If the change is performance related, include the before and after output of
`scripts/bench.sh` on the same machine.

## Risk

What could this break? Does it change the Raft wire format, the RESP surface,
the WAL format, or the durability guarantees?

## Checklist

- [ ] The change has a test.
- [ ] The README, API, and operations docs are updated when behavior changes.
- [ ] New dependencies are listed in THIRD_PARTY.md.
