# Quorum

**A distributed key-value store that keeps every acknowledged write, built on a from-scratch implementation of the Raft consensus algorithm in Rust.**

[![CI](https://github.com/MuaazTasawar/quorum/actions/workflows/ci.yml/badge.svg)](https://github.com/MuaazTasawar/quorum/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/MuaazTasawar/quorum)](https://github.com/MuaazTasawar/quorum/releases)
![Rust](https://img.shields.io/badge/rust-1.90%2B-orange?logo=rust)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

A cluster of three or five nodes keeps one consistent copy of your data. As long as more than half of them are up and can
reach each other, it takes reads and writes. If the leader dies in the middle of a write, the others elect a new one in
about two seconds, and nothing that was acknowledged is lost.

No `openraft`, no `raft-rs`, no consensus library of any kind: elections, replication, membership changes and snapshots are
written directly from the [Raft paper](https://raft.github.io/raft.pdf) and tested hard.

**Tried for 48 hours on five machines in three data centres**, with a power loss, a network cut, a frozen machine or
something like it every few minutes, 452 in all: each of 16.8 million writes was right on every node, and the last hours
were as fast as the first. [How, and what it found](docs/benchmarks.md#results-48-hours-under-faults).

## What it does

- **Linearizable reads and writes** over plain HTTP, and a Rust client that finds the leader and retries safely.
- **Transactions**: compare-and-set, and writes to several keys that take effect together or not at all.
- **Exactly-once writes** in a client session: a write whose answer got lost can be sent again.
- **Keys listed by prefix**, in order, and **keys that expire**.
- **More data than memory**, if you want it: keys and values in a file on the disk with a cache in front.
- **Backup of a running cluster** with one request, and a restore that refuses damaged files.
- **Nodes added, removed and upgraded** while the cluster goes on working.
- **Security**: API tokens with roles, HTTPS, mutual TLS between the nodes, certificates renewed without a restart.
- **Seeing what goes on**: Prometheus metrics with alert rules, a live dashboard, JSON logs.

Everything with its details, and **what it does not do**: [docs/features.md](docs/features.md).

## Quick start

Download the package for your system from the [releases](https://github.com/MuaazTasawar/quorum/releases) and unpack it:
Linux and macOS (x86-64 and ARM), Windows (x86-64). Nothing needs to be installed. Or build it with Rust 1.90 or newer:
`cargo build --release --locked`; the program is then `target/release/node`.

One node, to look around. On Linux or macOS:

```bash
QUORUM_NODE_ID=1 QUORUM_LISTEN_ADDR=127.0.0.1:7000 QUORUM_METRICS_ADDR=127.0.0.1:8000 ./quorum-node
```

In PowerShell:

```powershell
$env:QUORUM_NODE_ID = "1"; $env:QUORUM_LISTEN_ADDR = "127.0.0.1:7000"; $env:QUORUM_METRICS_ADDR = "127.0.0.1:8000"
.\quorum-node.exe
```

Then, in another terminal (`curl.exe` in PowerShell):

```bash
curl -X PUT localhost:8000/kv/greeting --data hello -H "content-type: application/octet-stream"
curl localhost:8000/kv/greeting
```

and open <http://localhost:8000/dashboard>.

The programs are not signed. Windows may warn when you start one you downloaded; on macOS, run
`xattr -d com.apple.quarantine quorum-*` in the unpacked folder first. `SHA256SUMS` in the release lets you check what you
got.

**Five nodes, and killing the leader**, with Docker:

```bash
docker compose up -d --build     # the nodes answer on localhost:18001 to 18005
docker kill quorum-node1         # or whichever one leads; the others carry on
```

`scripts/demo.ps1` does it step by step. More ways to run a cluster on one computer:
[docs/local-clusters.md](docs/local-clusters.md).

**On real machines**: [docs/operations.md](docs/operations.md), from installing to replacing a lost node.

## From Rust

```rust
let db = QuorumClient::new(nodes);              // id -> "host:port"
db.open_session().await?;                       // retries are now safe
db.put("greeting", "hello").await?;
let first = db.compare_and_set("visits", None, "1").await?;

let transfer = Transaction::new()
    .if_absent("receipt-7")
    .put("alice", "90")
    .put("bob", "110")
    .put("receipt-7", "10");
if let Committed::Conflict { key } = db.commit(transfer).await? {
    println!("nothing was written, because of {key}");
}
```

[docs/client.md](docs/client.md) has the rest. From any other language, use the [HTTP API](docs/api.md).

## How fast

Five AWS machines (c7i-flex.large, 2 vCPUs) in three data centres, with HTTPS, tokens and mutual TLS, values of 128 bytes:

| | Throughput | p50 | p99 |
|---|---:|---:|---:|
| Writes, 1 client | 110-128 /s | 7.8-9.1 ms | 8.7-9.9 ms |
| Writes, 256 clients | 16,000-17,000 /s | 14.5-15.5 ms | 23-24 ms |
| Linearizable reads, 64 clients | 17,700-29,600 /s | 2.1-3.6 ms | 3.1-4.6 ms |
| The leader's machine, or its whole data centre, loses power | writes resume in **2.0-2.3 s** | | |

Every write is flushed to the disks of more than half of the nodes before it is acknowledged. Method, other machines and
more results: [docs/benchmarks.md](docs/benchmarks.md).

## How it is tested

1034 tests, among them real clusters that are crashed, cut apart and restarted, and seeded simulations whose every history
is checked for linearizability. Each mechanism was also broken on purpose to see that a test notices. CI fills a node's disk,
restores a backup, and upgrades a cluster from an older build under load. [docs/testing.md](docs/testing.md) explains all of
it, and [what it found](docs/testing.md#bugs-this-project-found-and-fixed).

```bash
cargo test --workspace --no-fail-fast
```

## Documentation

| To use it | |
|---|---|
| [operations.md](docs/operations.md) | Set up, watch, repair: start here for real machines |
| [configuration.md](docs/configuration.md) | Every setting |
| [api.md](docs/api.md), [client.md](docs/client.md) | The HTTP API, the Rust client |
| [security.md](docs/security.md) | Tokens, TLS, certificates, and what is not protected |
| [backup.md](docs/backup.md), [upgrading.md](docs/upgrading.md) | Backup and restore, new versions |
| [observability.md](docs/observability.md) | Metrics, alert rules, the dashboard |
| [CHANGELOG.md](CHANGELOG.md) | What changed, and what a version number promises |

| To understand it | |
|---|---|
| [design.md](docs/design.md) | Architecture, Raft, files and wire format, with a map from the paper to the code |
| [features.md](docs/features.md) | Every feature, the known limits, how it grew |
| [testing.md](docs/testing.md) | Test layers, the simulation, the chaos tool |
| [benchmarks.md](docs/benchmarks.md) | All measurements |

## License

MIT, see [LICENSE](LICENSE).
