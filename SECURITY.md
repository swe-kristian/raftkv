# Security policy

## Supported versions

| Version | Supported |
| --- | --- |
| 1.0.x | yes |
| older | no |

## Threat model

raftkv is designed for a trusted network. The RESP2 protocol in 1.0.0 has no
authentication. A client that can reach the client port can read and write
every key and call FLUSHDB. The peer port trusts any process that can reach it
unless TLS with a client certificate is enabled.

Security boundaries:

- RESP2 listener: unauthenticated by default. Use TLS and a private network.
- Peer listener: unauthenticated by default. Use `--tls-ca` to require a
  certificate signed by the cluster CA.
- Data directory: contains the WAL and store in plaintext. Protect it with
  filesystem permissions and disk encryption.
- Chaos harness: runs on loopback with plaintext and should never be exposed.

Out of scope for 1.0.0:

- AUTH, ACLs, and per-key permissions.
- Encryption at rest.
- Audit logging of individual commands.
- Protection from a malicious operator with filesystem access.

## Reporting a vulnerability

Email security@kristian-espedido.github.io with a description, the affected
version, the reproduction steps, and the impact. Do not open a public issue.

You will receive an acknowledgement within three business days. If a fix is
warranted, a patch release will be issued and the reporter will be credited in
the changelog unless they prefer otherwise.

## Safe deployment checklist

- Bind the client port to a private interface or localhost.
- Enable TLS with a CA and per-node certificates.
- Put the data directory on encrypted storage with restricted permissions.
- Run the process as an unprivileged user.
- Do not expose the Raft peer port outside the cluster.
- Monitor `INFO` for unexpected role changes and dropped peer messages.
