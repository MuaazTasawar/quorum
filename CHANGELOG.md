# Changelog

Quorum follows [semantic versioning](https://semver.org). What the numbers promise from 1.0.0 on:

- **Within 1.x**, a cluster can be upgraded node by node without stopping, from any older 1.x to a newer one
  ([docs/upgrading.md](docs/upgrading.md)). A newer build reads the data and the backups of every older one.
- The HTTP API, the settings, the names of the metrics and the arguments of `quorum-node` keep working as they are. New ones
  may be added.
- Not covered: the Rust interfaces of the crates inside this repository, the text of log lines, and the output and arguments
  of `quorum-bench` and `quorum-chaos`.

## 1.0.0

The first release, with ready-built programs for Linux, macOS and Windows.

**What it is**: a replicated key-value store over HTTP, on an implementation of Raft written from scratch.
[README.md](https://github.com/MuaazTasawar/quorum/blob/v1.0.0/README.md) has a quick start, and
[docs/operations.md](https://github.com/MuaazTasawar/quorum/blob/v1.0.0/docs/operations.md) explains how to run it on real
machines.

- Linearizable reads and writes, transactions, exactly-once writes in a session, listing by prefix, keys that expire.
- Data in memory, or on the disk for more than fits in memory.
- Backup and restore, membership changes and upgrades while the cluster runs.
- API tokens, HTTPS, mutual TLS between nodes, certificates renewed without a restart.
- Prometheus metrics with alert rules, a dashboard, a Rust client library.

**How it was tried**: 48 hours on five machines in three data centres with 452 faults. None of 16.8 million acknowledged writes
was lost or wrong.

**Know before you use it**

- It is new: nobody but its author has run it in production, and no outsider has reviewed it.
- There is no certificate revocation, rate limit, permission per key or audit log. The
  [known limits](https://github.com/MuaazTasawar/quorum/blob/v1.0.0/docs/features.md#known-limitations) have the rest.
- The programs are not signed: Windows and macOS warn about them. Compare `SHA256SUMS`.
- The Linux programs need glibc 2.35 or newer (Ubuntu 22.04, Debian 12 and later). `quorum-bench` and `quorum-chaos` also need
  OpenSSL 3.

**Coming from a build of this repository**: from Phase 60 (December 2026) or later, upgrade node by node. The Docker image now
calls the program `quorum-node`; it was `node`.
