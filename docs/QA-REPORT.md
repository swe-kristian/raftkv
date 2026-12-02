# QA report

Release: 1.0.0
Date: 2026-12-01
Tester: Kristian Raymund A. Espedido

## Test matrix

| Layer | Command | Result |
| --- | --- | --- |
| Unit | `go test ./... -count=1` | pass |
| Race | `go test ./... -race -count=1` | pass |
| Vet | `go vet ./...` | pass |
| Format | `gofmt -l .` | clean |
| Integration | `go test ./internal/integration/... -v` | 3 tests pass |
| Chaos | `go run ./cmd/chaos --scenario all --ops 16 --clients 2` | 5 scenarios pass |
| Benchmark | `DURATION=30s CLIENTS=16 ./scripts/bench.sh` | 1,988 ops/sec, 0 errors |
| etcd comparison | `TOTAL=50000 ./scripts/bench-etcd.sh` | 9,809 puts/sec |

## Test count and coverage

55 test functions and 2 fuzz functions.

| Package | Coverage |
| --- | --- |
| internal/raft | 73.4% |
| internal/resp | 89.8% |
| internal/store | 86.5% |
| internal/transport | 86.8% |
| internal/wal | 69.9% |
| internal/chaos | 40.8% |
| internal/server | covered by integration tests, not unit-measured |
| internal/node | covered by integration tests, not unit-measured |
| cmd/* | covered by manual and chaos runs |

The server and node packages are exercised end to end by the integration and
chaos suites. Their unit coverage is zero because the tests live in other
packages; the next step is to move the integration tests into a shared test
binary so coverage is attributed correctly.

## Defects found and fixed

1. Election message storm. `handleAppendResp` sent another AppendEntries after
   every acknowledgement, including heartbeats, which caused a 1.28M msg/s
   loop and dropped ticks. Fixed by only replicating while the follower is
   behind. Verified with an idle-cluster message count and 15 repeated raft
   test runs.
2. Shutdown deadlock. `Node.Close` waited on `serveDone`, a channel that was
   never closed. Replaced with a `sync.WaitGroup` around the two listener
   goroutines.
3. Integration race. The test read every node's store immediately after a
   write. Replication is asynchronous, so the test now polls with a 5 second
   deadline.
4. Leader redirect to self. A node that remembered itself as leader but had
   stepped down answered MOVED pointing at itself. `leaderTarget` now returns
   `errLeadershipChanging` and the server answers TRYAGAIN.
5. Linearizability checker false positive. The first event-based checker
   allowed a GET to linearize before an earlier-returning SET. Replaced with a
   permutation search that respects real-time order; unit tests cover a stale
   read and an impossible read.
6. Chaos checker stack overflow. The event search recursed without backtracking
   pending state. The replacement search has an expansion budget and a 24
   operation cap.
7. Chaos message-loss starvation. Blocking half the links could leave no
   quorum. The scenario now blocks a third of the links for 750 ms.

## Known defects and limitations

- Throughput drops above 32 concurrent writers. See BENCHMARKS.md.
- Membership changes are single-server, not joint consensus.
- Snapshots are synchronous.
- TLS is implemented but not exercised in chaos.
- The linearizability checker is limited to 24 operations and 750,000
  expansions.
- `internal/server` and `internal/node` have no package-local unit tests.

## Sign-off

All stories in `docs/STORIES.md` have a passing test. The race detector is
clean. All chaos scenarios pass. The benchmark and etcd comparison are
recorded. The known limitations are documented and none of them violate the
consistency guarantees the release claims.

Approved for 1.0.0 on 2026-12-01.
