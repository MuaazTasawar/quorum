# Clusters on one computer

From source, with Docker Compose, and the demo that kills the leader. To run Quorum for real see [operations.md](operations.md).

## Quick Start

### Prerequisites

- **Rust 1.90 or newer** (stable)
- On Windows, the MSVC build tools (the `ring` crate used by TLS needs a C compiler)
- On Linux, `pkg-config` and the OpenSSL headers (`sudo apt install pkg-config libssl-dev`), for the HTTP client the SDK and the tools use. The node itself does not need them
- **Docker + Docker Compose**, only for the 5-node demo

### Run the test suite

```bash
cargo test --workspace --no-fail-fast
```

Expect **1034 tests** (6 more on Linux, 4 on macOS). `QUORUM_TEST_DATA=disk cargo test -p node --tests` runs the cluster tests with every node's data on the disk. [`.cargo/config.toml`](../.cargo/config.toml) runs two test binaries' tests at a time because every cluster test runs real nodes with real timers; `RUST_TEST_THREADS=8 cargo test` overrides it on a fast machine.

### Run a single node

```powershell
$env:QUORUM_NODE_ID = "1"
$env:QUORUM_LISTEN_ADDR = "127.0.0.1:7000"
$env:QUORUM_METRICS_ADDR = "127.0.0.1:8000"
$env:QUORUM_STORAGE_DIR = "./data/node1"
cargo run -p node
```

```powershell
Invoke-RestMethod -Method Put -Uri "http://localhost:8000/kv/foo" -ContentType "application/json" -Body '{"value":"bar"}'
Invoke-RestMethod -Uri "http://localhost:8000/kv/foo"
```

Open `http://localhost:8000/dashboard` for the live view.

### Run a 3-node cluster locally

This port layout matches what the [chaos CLI](testing.md#chaos-testing-cli) expects (API `8001–8003`, Raft `7001–7003`). Run each in its own terminal:

```bash
QUORUM_NODE_ID=1 QUORUM_LISTEN_ADDR=127.0.0.1:7001 QUORUM_METRICS_ADDR=127.0.0.1:8001 \
QUORUM_PEERS="2=127.0.0.1:7002,3=127.0.0.1:7003" QUORUM_STORAGE_DIR=./data/n1 cargo run -p node

QUORUM_NODE_ID=2 QUORUM_LISTEN_ADDR=127.0.0.1:7002 QUORUM_METRICS_ADDR=127.0.0.1:8002 \
QUORUM_PEERS="1=127.0.0.1:7001,3=127.0.0.1:7003" QUORUM_STORAGE_DIR=./data/n2 cargo run -p node

QUORUM_NODE_ID=3 QUORUM_LISTEN_ADDR=127.0.0.1:7003 QUORUM_METRICS_ADDR=127.0.0.1:8003 \
QUORUM_PEERS="1=127.0.0.1:7001,2=127.0.0.1:7002" QUORUM_STORAGE_DIR=./data/n3 cargo run -p node
```

Then open `http://localhost:8001/dashboard?nodes=localhost:8001,localhost:8002,localhost:8003`.

### Add a fourth node

```bash
QUORUM_NODE_ID=4 QUORUM_JOIN=true QUORUM_LISTEN_ADDR=127.0.0.1:7004 QUORUM_METRICS_ADDR=127.0.0.1:8004 \
QUORUM_PEERS="1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003" QUORUM_STORAGE_DIR=./data/n4 cargo run -p node

curl -s -X POST localhost:8001/admin/members -H 'content-type: application/json' -d '{"id":4,"addr":"127.0.0.1:7004"}'
```

Send the request to the leader (a follower answers with `leader_hint`). The node joins as a learner, catches up, and is promoted.

### Run the 5-node Docker Compose cluster

```bash
docker compose up -d --build
docker compose ps
```

| Service | Container | Host API port | Data volume |
|---|---|---|---|
| `node1` … `node5` | `quorum-node1` … `quorum-node5` | `18001` … `18005` | `node1-data` … `node5-data` |

- **Multi-stage `Dockerfile`**: compiles `node` in `rust:1-slim-bookworm`, ships only the binary on `debian:bookworm-slim`.
- **Raft port `7000` is internal only.** Only the HTTP API is published to the host.
- **`restart: "no"`** is deliberate: a killed node stays down so you can watch the survivors elect a new leader. `docker compose start nodeN` brings it back, and its named volume means it rejoins with its log intact.
- `docker compose stop` ends each node in about a second: on SIGTERM (or Ctrl-C) a node answers the requests it was working on and exits. A write cut off this way is a `503` with `outcome_unknown: true`.
- **A stopped leader hands over first:** it picks the follower holding the most of the log, takes no new writes (they are answered "not the leader" with that follower as `leader_hint`), waits until that follower holds everything and its own waiting writes are answered, then tells it to campaign at once (`TimeoutNow`, Raft dissertation §3.10). Writes paused for 0.2-0.8 s instead of 1.8-2.6 s on the Compose cluster, and no write was left with an unknown outcome. If no follower takes over within an election timeout, the node stops anyway.
- **Upgrading without downtime:** replace one node at a time, the leader last, and wait until each has caught up (`last_applied` in `/health`) before the next. Old and new builds work side by side meanwhile, and can go back until the last one is upgraded: [docs/upgrading.md](upgrading.md).
- `docker compose down -v` removes the containers **and** the data volumes.
- **Peer mutual TLS:** `cargo run -p certgen -- cluster --nodes 5 --out certs`, then `docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d --build`. Each node gets the CA certificate and its own certificate and key (never the CA key).
  Run end to end: the nodes log `mutual TLS is on for the Raft peer port`, and kill, pause and partition behave as
  without TLS. A node given a certificate from another CA is shut out while the other four carry on, and the logs say
  why in words: the node that checks a certificate logs `its certificate is not signed by this cluster's CA`, the node
  that was refused logs `it rejected this node's certificate (...); most likely the two nodes do not share a cluster CA`.

## The Demo: Killing the Leader

The point of the project is watching a cluster survive a real crash. [`scripts/demo.ps1`](../scripts/demo.ps1) does all of it:

```powershell
.\scripts\demo.ps1
```

It starts the 5-node cluster, writes a key through the leader, `docker kill`s the leader's container, waits for the survivors to elect a new leader at a higher term, and reads the key back from it.

```mermaid
sequenceDiagram
    autonumber
    actor You
    participant L as Leader (e.g. node5)
    participant S as Surviving nodes (1-4)

    You->>L: PUT /kv/demo {"value":"quorum-works"}
    L-->>You: applied: true
    You->>L: docker kill quorum-node5
    Note over L: hard process death - no shutdown hooks
    Note over S: followers stop receiving heartbeats
    S->>S: one node's timer fires first: pre-vote, then election
    S->>S: it wins 3 of 5 votes, becomes Leader at a higher term
    S->>S: new leader appends NoOp - commits everything before it
    You->>S: GET /kv/demo (on the new leader)
    S-->>You: "quorum-works"
    Note over You,S: zero data loss
```

With the default 1 s election timeout, failover takes roughly 1.5–2 s. A leader that is stopped (`docker compose stop node1`) rather than killed hands leadership over first, and writes pause for well under a second. To simulate a network partition instead of a crash:

```bash
docker network disconnect quorum-net quorum-node3
docker network connect quorum-net quorum-node3   # it catches up through AppendEntries or InstallSnapshot
```
