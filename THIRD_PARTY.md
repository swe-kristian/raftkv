# Third-party notices

raftkv is written in Go and depends on the Go standard library. It has no
external runtime dependencies in 1.0.0.

| Component | Version | License | Use |
| --- | --- | --- | --- |
| Go standard library | Go 1.23 | BSD-3-Clause | net, crypto/tls, log/slog, sync, encoding/binary, and the rest of the runtime |
| etcd | 3.5.17 | Apache-2.0 | Used only by `scripts/bench-etcd.sh` for the performance comparison; not linked or distributed |
| etcd benchmark tool | 3.5.17 | Apache-2.0 | Built from the etcd source tree for the comparison; not linked or distributed |

The etcd binaries and source are downloaded by the benchmark script into a
scratch directory. They are not part of the raftkv distribution and are not
covered by the raftkv Apache-2.0 license.

The linearizability checker is original code. It follows the standard
real-time-order enumeration for a register; no Porcupine or Jepsen code is
included.

The RESP2 parser and writer are original implementations of the public Redis
protocol. Redis is a trademark of Salvatore Sanfilippo. raftkv is not
affiliated with Redis Ltd. or with the etcd project.
