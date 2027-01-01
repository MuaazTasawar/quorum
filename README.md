<div align="center">

# 🗳️ Quorum

**A distributed key-value store that keeps every acknowledged write, built on a from-scratch implementation of the Raft consensus algorithm in Rust.**

[![CI](https://github.com/MuaazTasawar/quorum/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MuaazTasawar/quorum/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/MuaazTasawar/quorum)](https://github.com/MuaazTasawar/quorum/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Rust](https://img.shields.io/badge/Rust-1.90%2B-DEA584?logo=rust&logoColor=white)
![Tokio](https://img.shields.io/badge/async-Tokio-1f6feb)
![Axum](https://img.shields.io/badge/HTTP-Axum%200.8-5b21b6)
![TLS](https://img.shields.io/badge/TLS-rustls%20%2B%20mutual%20TLS-2ea043)
![Prometheus](https://img.shields.io/badge/metrics-Prometheus-E6522C?logo=prometheus&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Kill the leader in the middle of a write: the others elect a new one in about two seconds, and nothing that was
acknowledged is lost.

[Quick start](#quick-start) · [Screenshots](#screenshots) · [Architecture](#architecture) · [Performance](#how-fast) · [API](docs/api.md) · [Operations](docs/operations.md) · [Documentation](#documentation)

[![Five nodes take writes. The leader is killed, node 2 takes over, and the key written before is still there](docs/media/quorum-demo.gif)](https://cdn.jsdelivr.net/gh/MuaazTasawar/quorum@v1.0.0/docs/media/quorum-demo.mp4)

<sub>Click the picture for the full run (1:34, captions, no sound).</sub>

</div>

---

## Table of contents

1. [Overview](#overview)
2. [What it does](#what-it-does)
3. [Screenshots](#screenshots)
4. [Quick start](#quick-start)
5. [Architecture](#architecture)
6. [From Rust](#from-rust)
7. [How fast](#how-fast)
8. [How it is tested](#how-it-is-tested)
9. [Documentation](#documentation)
10. [License](#license)

---

## Overview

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

---

## Screenshots

All pictures and the video show one real run: five nodes on one Windows PC, a debug build, recorded as it happened.
[Watch the whole of it](https://cdn.jsdelivr.net/gh/MuaazTasawar/quorum@v1.0.0/docs/media/quorum-demo.mp4): start, write, kill the leader, bring it back.

<div align="center">

<img src="docs/media/dashboard.png" alt="The dashboard with five healthy nodes. Node 4 leads, and a graph on each node shows the writes coming in" width="900">

<i>The dashboard that every node serves, while a client writes</i>

<br>

<img src="docs/media/leader-killed.png" alt="Node 4 is unreachable and outlined in red. Node 2 is the leader of term 2, and the events below list the change" width="900">

<i>Seconds after node 4, the leader, was killed: node 2 has taken over and writes go on</i>

| `quorum-chaos status` with a node down | What the client saw of the whole run |
|:-:|:-:|
| <img src="docs/media/status.png" width="430" alt="A table of the five nodes. Node 4 is unreachable, node 2 leads, and the cluster can lose one more"> | <img src="docs/media/client-result.png" width="430" alt="11225 writes, no errors, and the longest one took 2.3 seconds"> |

</div>

In those 50 seconds the client made 11,225 writes and got no error. The longest one waited 2.3 seconds: that was the election.

---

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

---

## Architecture

```mermaid
flowchart LR
    C(["Clients<br/>HTTP or the Rust library"])
    subgraph Cluster
        L["<b>Leader</b><br/>log on disk, key-value store"]
        F1["Follower<br/>log on disk, key-value store"]
        F2["Follower<br/>log on disk, key-value store"]
    end
    C -->|"1. write"| L
    L -->|"2. replicate"| F1
    L -->|"2. replicate"| F2
    F1 -.->|"3. stored"| L
    F2 -.->|"3. stored"| L
    L -->|"4. acknowledged, once a majority has it on disk"| C
```

Inside a node, one task owns all of the Raft state, so nothing is shared behind locks. The algorithm is a crate of its own
that knows no network, disk or clock, so it can be tested on its own, down to single messages.
[docs/design.md](docs/design.md) goes through all of it, with a map from the Raft paper to the code.

---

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

---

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

---

## How it is tested

1034 tests, among them real clusters that are crashed, cut apart and restarted, and seeded simulations whose every history
is checked for linearizability. Each mechanism was also broken on purpose to see that a test notices. CI fills a node's disk,
restores a backup, and upgrades a cluster from an older build under load. [docs/testing.md](docs/testing.md) explains all of
it, and [what it found](docs/testing.md#bugs-this-project-found-and-fixed).

```bash
cargo test --workspace --no-fail-fast
```

---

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

---

## License

MIT, see [LICENSE](LICENSE).
