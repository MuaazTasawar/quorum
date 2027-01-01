<div align="center">

# Quorum

**An embeddable, strongly-consistent key-value store built on a from-scratch implementation of the Raft consensus algorithm, written in Rust.**

![Rust](https://img.shields.io/badge/rust-1.90%2B-orange?logo=rust)
![Async](https://img.shields.io/badge/runtime-tokio-blueviolet)
![Tests](https://img.shields.io/badge/tests-1033_passing-brightgreen)
![Consensus](https://img.shields.io/badge/consensus-from_scratch-blue)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

No `openraft`. No `raft-rs`. No consensus library of any kind.

[Overview](#overview) · [Features](#feature-matrix) · [Architecture](#architecture) · [Raft](#raft-implementation) · [Quick Start](#quick-start) · [API](#http-api-reference) · [Demo](#the-demo-killing-the-leader) · [Limitations](#known-limitations)

</div>

---

## Table of Contents

1. [Overview](#overview)
2. [Feature Matrix](#feature-matrix)
3. [Architecture](#architecture)
4. [Inside a Node](#inside-a-node)
5. [Raft Implementation](#raft-implementation)
6. [Storage and Durability](#storage-and-durability)
7. [Networking and Wire Protocol](#networking-and-wire-protocol)
8. [HTTP API Reference](#http-api-reference)
9. [Configuration](#configuration)
10. [Quick Start](#quick-start)
11. [Rust Client SDK](#rust-client-sdk)
12. [The Demo: Killing the Leader](#the-demo-killing-the-leader)
13. [Security](#security)
14. [Observability](#observability)
15. [Chaos Testing CLI](#chaos-testing-cli)
16. [Testing Strategy](#testing-strategy)
17. [Bugs This Project Found (and Fixed)](#bugs-this-project-found-and-fixed)
18. [Safety Properties Checklist](#safety-properties-checklist)
19. [Performance](#performance)
20. [Known Limitations](#known-limitations)
21. [Roadmap](#roadmap)
22. [Troubleshooting](#troubleshooting)
23. [Project Stats](#project-stats)
24. [References](#references)
25. [License](#license)

---

## Overview

Quorum is a distributed key-value store. A cluster of N nodes keeps a single, consistent copy of the data. As long as a **majority** of nodes are alive and can talk to each other, the cluster keeps accepting reads and writes. If the leader dies mid-write, the survivors elect a new one and **no acknowledged write is lost**.

Every line of election, replication, commit, membership and snapshot-transfer logic in [`crates/raft-core`](crates/raft-core) was written directly from the Raft paper ([*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf), Ongaro & Ousterhout) and Ongaro's dissertation. The central claim is backed by integration tests that start real clusters, hard-kill the leader with no graceful shutdown, and assert that the newly elected leader still serves every acknowledged write.

### Why this exists

Most "distributed systems" portfolio projects wrap a REST API around an existing consensus crate. That shows you can *use* Raft. This project shows something different: that the algorithm itself, including the safety properties that are easy to get subtly wrong, was implemented, tested and debugged from first principles, and then hardened into something you could actually run: durable state, linearizable reads, membership changes, snapshots, backpressure, metrics, authentication and TLS.

### Highlights

- **Raft from scratch**: leader election with **pre-vote** and **check-quorum**, log replication with conflict-index backtracking, conflict-only truncation, the current-term-only commit rule, and a leader no-op on election.
- **Linearizable reads** via the ReadIndex protocol (§6.4 of the dissertation): a leader proves it is still the leader with a heartbeat round before answering. Followers can answer linearizable reads too, after asking the leader for its commit index. Fast, possibly-stale local reads are an explicit opt-in.
- **Transactions**: compare-and-set and writes to several keys that take effect together or not at all, retried safely inside a client session.
- **Listing and expiry**: keys listed by prefix in order, each page one moment of the data; keys with a time to live, removed through the log so that no node ever differs about which keys exist.
- **Membership changes** through the log: single-server add/remove, with new nodes catching up as non-voting **learners** before they count toward a majority.
- **Log compaction**: automatic snapshots, log trimming, and streamed **InstallSnapshot** transfer to followers that fall behind the compacted prefix, all of it done off the event loop so the node keeps answering.
- **Durable by construction**: write-ahead log with **group commit** (one `fsync` for a batch of writes), a checksum on every record, torn-tail recovery, `current_term`/`voted_for` persisted before any vote or acknowledgement, versioned and checksummed snapshot files.
- **More data than memory**: a node can keep its keys and values in a file on the disk, with only the newest writes and a cache in memory. Same guarantees, same snapshots; nodes of both kinds can be in one cluster.
- **Backup and restore**: one request downloads everything acknowledged so far while the cluster keeps running; one command per node starts a new cluster from it. Damaged files and directories with data in them are refused. See [docs/backup.md](docs/backup.md).
- **Pure core**: `raft-core` performs zero I/O. No sockets, no timers, no disk. Its logic is deterministic functions over plain data, unit-tested in isolation.
- **Honest request lifecycle**: bounded queues with `503 Retry-After` under overload, per-request deadlines, and an `outcome_unknown` flag so a client never mistakes "maybe applied" for "failed".
- **Production edges**: API tokens with read/write/admin roles, TLS for the HTTP API and mutual TLS between nodes (rustls), Prometheus `/metrics`, a live `/dashboard`, structured JSON logs.
- **Smart client SDK**: leader discovery, redirect following, retry with exponential backoff and jitter, binary-safe values, and refusal to replay writes whose outcome is unknown.
- **1033 tests** across unit, integration, real-process and scripted-server layers, with mutation checks run against each new mechanism.

---

## Feature Matrix

| Area | Status | Notes |
|---|---|---|
| Leader election (randomized timeouts) | ✅ | Configurable, 1–2 s by default; §5.2 |
| Up-to-date-log vote restriction | ✅ | §5.4.1 |
| Pre-vote | ✅ | A partitioned node cannot inflate terms and disrupt the cluster when it returns |
| Check-quorum | ✅ | A leader cut off from a majority steps down on its own |
| Log replication / `AppendEntries` | ✅ | Doubles as heartbeat; responses echo the index they confirm; bounded messages, at most 4 unconfirmed per follower |
| Conflict-only truncation | ✅ | Delayed or duplicated `AppendEntries` can never delete matching entries |
| Current-term-only commit rule | ✅ | §5.4.2 |
| Leader no-op on election | ✅ | §8, found via an integration test (see [below](#bugs-this-project-found-and-fixed)) |
| Persisted `current_term` / `voted_for` | ✅ | `fsync`ed before any vote or acknowledgement |
| Write-ahead log, group commit | ✅ | One `fsync` per batch (`QUORUM_MAX_BATCH`), CRC-32 on every record, torn-tail recovery |
| Linearizable reads (ReadIndex) | ✅ | Default; `QUORUM_LOCAL_READS=true` opts into fast, possibly stale reads |
| Linearizable reads from followers | ✅ | `QUORUM_FOLLOWER_READS=true`; SDK option `read_from_any_node` |
| Request deadlines + `outcome_unknown` | ✅ | Pending writes fail fast when leadership is lost |
| Backpressure | ✅ | Bounded queues, `503` + `Retry-After` |
| Membership changes | ✅ | Single-server add/remove through the log, learner catch-up, self-removal |
| Snapshots + log compaction | ✅ | Every 10 000 applied entries by default |
| `InstallSnapshot` RPC | ✅ | Streamed in chunks (sliding window) from and to files, checksummed, resumed after a restart |
| Keys and values on the disk | ✅ | `QUORUM_DATA=disk`, for more data than fits in memory; per node, may be changed at a restart |
| Backup and restore | ✅ | `GET /admin/backup`, `node check-backup`, `node restore`; [guide](docs/backup.md) |
| Upgrades without downtime | ✅ | Old and new builds side by side; new formats only once every node knows them; [guide](docs/upgrading.md) |
| Binary-safe values | ✅ | Raw `application/octet-stream` or JSON with `value_b64` |
| API authentication | ✅ | Bearer tokens, read < write < admin, fails closed |
| TLS for the HTTP API | ✅ | rustls, TLS 1.2 / 1.3 |
| Prometheus metrics + dashboard | ✅ | `/metrics`, `/dashboard`, alert rules in [docs/observability.md](docs/observability.md) |
| Rust client SDK | ✅ | Leader tracking, retries, tokens, TLS |
| Docker Compose 5-node cluster | ✅ | Named volumes, data survives a container restart; peer mTLS overlay |
| Certificate generator (`certgen`) | ✅ | Cluster CA + node certificates for HTTPS and peer mTLS in one command |
| Mutual TLS on the peer (Raft) port | ✅ | Both ends verified against the cluster CA, each certificate tied to one node id; off unless configured |
| Certificate reload | ✅ | Changed certificate, key and CA files used without a restart; unusable ones refused, the old ones stay |
| Exactly-once writes (client sessions) | ✅ | `POST /sessions` + numbered writes; replicated, snapshotted, survive leader changes; the SDK resends unknown writes safely; idle sessions closed by log time (opt-in) |
| Compare-and-set, multi-key transactions | ✅ | `POST /transactions`: checks (value, exists, absent) and up to 128 writes in one log entry; a retry in a session gets the first answer |
| List keys by prefix | ✅ | `GET /kv?prefix=`: in byte order, a page at a time, linearizable like any read, from followers too |
| Keys that expire | ✅ | `Quorum-Ttl-Ms` on a `PUT`, `ttl_ms` in a transaction; removed at the same log entry on every node |
| Seeded simulation + linearizability checker | ✅ | 5 nodes on virtual time, random partitions / crashes / restarts; every client history checked |
| Cross-platform chaos CLI | ✅ | Linux / macOS / Windows, local or Docker, any size; kill, pause, restart, partition; HTTPS `status` |
| Benchmarks (`bench`) | ✅ | Load generator: throughput, p50-p99.9, failover time; [results](docs/benchmarks.md) |

---

## Architecture

### System view

A Quorum cluster is a full mesh of identical nodes. Every node runs the same binary; roles (Leader / Follower / Candidate) are runtime state, not deployment configuration.

```mermaid
flowchart TB
    subgraph Clients["Clients"]
        SDK["Rust SDK<br/>QuorumClient"]
        CURL["curl / PowerShell<br/>any HTTP client"]
        PROM["Prometheus /<br/>dashboard"]
        CHAOS["chaos CLI"]
    end

    subgraph Cluster["Quorum cluster - full mesh over TCP :7000"]
        direction LR
        N1["Node 1<br/>LEADER"]
        N2["Node 2<br/>Follower"]
        N3["Node 3<br/>Follower"]
        N4["Node 4<br/>Follower"]
        N5["Node 5<br/>Follower"]
        N1 <-->|"Raft RPCs"| N2
        N1 <-->|"Raft RPCs"| N3
        N1 <-->|"Raft RPCs"| N4
        N1 <-->|"Raft RPCs"| N5
        N2 <-.->|"Raft RPCs"| N3
        N2 <-.->|"Raft RPCs"| N4
        N2 <-.->|"Raft RPCs"| N5
        N3 <-.->|"Raft RPCs"| N4
        N3 <-.->|"Raft RPCs"| N5
        N4 <-.->|"Raft RPCs"| N5
    end

    SDK -->|"HTTP(S) :8000<br/>PUT / GET / DELETE"| N1
    SDK -.->|"redirect via leader_hint"| N3
    CURL --> N2
    PROM -->|"/metrics, /health"| Cluster
    CHAOS -->|"/health polling<br/>kill / partition"| Cluster
```

### Workspace layout

```text
quorum/
├── Cargo.toml                  # Workspace root: shared dependency versions
├── Cargo.lock
├── Dockerfile                  # Multi-stage build -> minimal debian runtime image
├── docker-compose.yml          # 5-node cluster, one named data volume per node
├── docker-compose.tls.yml      # overlay: peer mutual TLS with certgen's certificates
├── deny.toml                   # Settings for the dependency check
├── .cargo/config.toml          # Test-runner settings (two test threads by default)
├── .github/workflows/
│   ├── ci.yml                  # Build, test, fmt, clippy, full disk, restore drill, Docker image
│   ├── dependencies.yml        # Known vulnerabilities in the dependencies, also weekly
│   └── freezes.yml             # Started by hand: how long nodes stop answering, against an older version
├── LICENSE
│
├── crates/
│   ├── encoding/               # How values become bytes, on disk and between nodes
│   │   └── src/{lib.rs, ser.rs, de.rs}
│   │
│   ├── raft-core/              # The algorithm. No I/O, no async, no network.
│   │   └── src/
│   │       ├── state.rs        #   Role, PersistentState, VolatileState, LeaderState
│   │       ├── clock.rs        #   time and randomness (overridable per thread for simulation)
│   │       ├── messages.rs     #   every RPC type and the RpcMessage envelope
│   │       ├── log.rs          #   Log with a snapshot base (works after compaction)
│   │       ├── election.rs     #   timeouts, VoteTally, RequestVote, PreVote
│   │       ├── replication.rs  #   AppendEntries both sides, commit-index advancement
│   │       ├── membership.rs   #   Membership, ConfigChange, ConfigHistory
│   │       └── snapshot_transfer.rs  # SnapshotSender / SnapshotAssembler
│   │
│   ├── storage/                # Durability + the state machine
│   │   └── src/
│   │       ├── wal.rs          #   write-ahead log: group commit, recovery, compaction
│   │       ├── hard_state.rs   #   current_term / voted_for with a CRC-32, atomically replaced
│   │       ├── snapshot.rs     #   versioned, CRC-32-checked snapshot files
│   │       ├── backup.rs       #   looks into a backup, restores one into an empty directory
│   │       ├── log_rewrite.rs  #   writes a trimmed log file while the node goes on
│   │       ├── persistence.rs  #   facade: open / recover / snapshot / compact
│   │       ├── kv_store.rs     #   Command {Put, Delete, Transaction, sessions, membership} + KvStore
│   │       ├── memory.rs       #   the keys and values in memory
│   │       ├── disk.rs         #   the same in a file (redb), with the newest writes on top of it
│   │       ├── ordered_file.rs #   what the database writes, sorted, joined and synced in steps
│   │       ├── stored_log.rs   #   log entries kept only for another node, in files instead of memory
│   │       ├── cluster_version.rs #  what the nodes of a cluster may write for each other
│   │       ├── formats.txt     #   recorded bytes of every format, and format_tests.rs that compares
│   │       ├── allocator.rs    #   freed memory goes back to the system
│   │       ├── disk_tests.rs   #   a store on the disk against one in memory, crashes, damage
│   │       ├── listing.rs      #   one page of the keys with a prefix
│   │       ├── transaction.rs  #   checks and writes that take effect together
│   │       ├── keys.rs         #   key validation shared by server and SDK
│   │       ├── base64.rs       #   strict RFC 4648 codec for value_b64, shared too
│   │       └── damage_tests.rs #   every reader against flipped bits, cuts and absurd lengths
│   │
│   ├── transport/              # Moves bytes. Knows nothing about Raft logic.
│   │   └── src/
│   │       ├── codec.rs        #   [u32 LE length][message] framing, 64 MiB cap
│   │       ├── tcp.rs          #   Connection (connect / accept / send / recv)
│   │       └── tls.rs          #   mutual TLS for peer connections (PeerTls)
│   │
│   ├── node/                   # The server binary: wires everything together
│   │   ├── src/
│   │   │   ├── main.rs         #   process bootstrap
│   │   │   ├── config.rs       #   environment-variable configuration
│   │   │   ├── cluster/        #   THE event loop: owns all Raft state
│   │   │   │   ├── mod.rs      #     Cluster struct, startup, the select! loop
│   │   │   │   ├── types.rs    #     public request / result / status types
│   │   │   │   ├── rpc.rs      #     inbound RPC dispatch, sending to peers
│   │   │   │   ├── election.rs #     pre-vote, elections, check-quorum, step-down
│   │   │   │   ├── replication.rs  # AppendEntries, WAL, commit and apply
│   │   │   │   ├── requests.rs #     group-committed writes, ReadIndex reads
│   │   │   │   ├── follower_reads.rs # linearizable reads answered by followers
│   │   │   │   ├── snapshot.rs #     snapshots, compaction, InstallSnapshot
│   │   │   │   ├── backup.rs   #     backups: when one may be taken, writing it
│   │   │   │   ├── jobs.rs     #     slow snapshot and log work, run on a blocking thread
│   │   │   │   ├── membership.rs   # membership changes, learners, peer links
│   │   │   │   ├── versions.rs #     raises the cluster version once every node is upgraded
│   │   │   │   ├── status.rs   #     the published ClusterSnapshot
│   │   │   │   └── tests/      #     unit tests, one file per topic
│   │   │   ├── commands.rs     #   `node check-backup` and `node restore`
│   │   │   ├── backup_stream.rs #  a backup's file as a response body
│   │   │   ├── network.rs      #   outbound reconnecting tasks + accept loop
│   │   │   ├── metrics_api.rs  #   Axum HTTP + WebSocket API
│   │   │   ├── metrics.rs      #   Prometheus text rendering, histograms
│   │   │   ├── auth.rs         #   API tokens and roles
│   │   │   ├── tls.rs          #   rustls server config and TLS listener
│   │   │   ├── errors.rs       #   AppError -> HTTP status mapping
│   │   │   └── dashboard.html  #   self-contained live cluster view
│   │   └── tests/              #   integration suites (see Testing Strategy)
│   │
│   ├── client/                 # Rust SDK
│   │   ├── src/{lib.rs, leader_tracking.rs}
│   │   ├── examples/smoke.rs   #   runnable tour against a live cluster
│   │   └── tests/behaviour_test.rs  # SDK against scripted fake servers
│   │
│   ├── chaos/                  # Failure-injection CLI
│   │   └── src/{main.rs, cluster.rs, plan.rs, run.rs, status.rs}
│   │
│   ├── certgen/                # Cluster CA + node certificates (HTTPS and peer mTLS)
│   │   └── src/main.rs
│   │
│   └── bench/                  # Load generator: throughput, latency percentiles, failover
│       └── src/{main.rs, stats.rs, parse.rs}
│
├── docs/
│   ├── backup.md               # taking, checking and restoring backups
│   ├── upgrading.md            # one node at a time, which builds work together, going back
│   ├── observability.md        # metric catalog, scrape config, alert rules
│   └── security.md             # tokens, TLS, what is not protected yet
│
└── scripts/
    ├── demo.ps1                # the leader-crash demo, end to end
    ├── aws_machines.py         # creates five nodes on real machines on AWS, and deletes them again
    ├── machines_trial.py       # measures such a cluster, breaks its machines, checks every write
    ├── endurance.py            # the same cluster for days: a fault every few minutes, every key checked each hour
    ├── backup_drill.py         # backup under load, everything deleted, restore, every write checked
    ├── upgrade_drill.py        # an older build upgraded node by node under load and crashes, and back
    ├── full_disk.py            # one node runs out of disk: nothing acknowledged is lost (Linux)
    ├── more_than_memory.py     # more data than memory, nodes killed, a lost one replaced, a restore (Linux)
    └── measure_freezes.py      # how long nodes stop answering under write load, for any builds
```

### Crate dependency graph

Dependencies point **inward** toward `raft-core`. `raft-core` depends on nothing in the workspace, which is what makes its tests trustworthy.

```mermaid
flowchart LR
    RC["raft-core<br/>pure algorithm"]
    ST["storage<br/>WAL, snapshots, KV"]
    TR["transport<br/>TCP framing"]
    ND["node<br/>server binary"]
    CL["client<br/>Rust SDK"]
    CH["chaos<br/>CLI"]

    ST --> RC
    TR --> RC
    ND --> RC
    ND --> ST
    ND --> TR
    CL --> RC
    CL --> ST

    CH -. "HTTP only<br/>no crate dependency" .-> ND
    CL -. "HTTP(S)" .-> ND
```

The client depends on `storage` only for the shared key-validation rules, so the SDK refuses exactly the keys the server would.

| Crate | Knows about | Deliberately does *not* know about |
|---|---|---|
| `raft-core` | Terms, logs, votes, membership, RPC data types | Sockets, disks, clocks-as-timers, what a "command" means |
| `transport` | Bytes, frames, TCP | Raft semantics (it just moves `RpcMessage` values) |
| `storage` | Durably persisting entries, hard state and snapshots; applying commands | That it is backing a Raft log |
| `node` | How to wire all of the above together | Algorithm internals (it calls into `raft-core`) |

---

## Inside a Node

### Concurrency model

All Raft state lives in **one struct (`Cluster`) owned by one task**. Nothing is shared behind locks. Every other task talks to it through bounded channels. This eliminates data races on consensus state by construction, and makes the event loop easy to reason about: each iteration handles one batch of events to completion.

```mermaid
flowchart LR
    subgraph Tasks["Tokio tasks inside one node process"]
        ACC["Accept loop<br/>+ one task per inbound conn"]
        OUT["Outbound task<br/>one per peer<br/>reconnect + backoff"]
        HTTP["Axum HTTP / WS server<br/>auth, TLS, metrics"]
        subgraph CORE["Cluster::run  -  single owner of all state"]
            SEL{{"tokio::select!"}}
            RAFT["raft-core functions"]
            WAL["Persistence<br/>WAL + hard state + snapshots"]
            KV["KvStore"]
            SEL --> RAFT
            RAFT --> WAL
            RAFT --> KV
        end
    end

    PEERS(["Peer nodes"])
    CLIENTS(["HTTP clients"])

    PEERS -->|"TCP :7000"| ACC
    ACC -->|"inbox: NodeId, RpcMessage"| SEL
    SEL -->|"per-peer outbox"| OUT
    OUT -->|"TCP"| PEERS

    CLIENTS --> HTTP
    HTTP -->|"command / query / admin<br/>with oneshot reply"| SEL
    SEL -->|"watch: ClusterSnapshot"| HTTP
```

Every queue is bounded by `QUORUM_CHANNEL_CAPACITY` (default 1024). When a client queue is full the HTTP layer answers `503` with `Retry-After` instead of queueing without limit; when a peer's outbox is full the message is dropped (Raft retransmits on the next heartbeat) and counted in `dropped_messages`.

### The event loop

```rust
loop {
    tokio::select! {
        Some((from, msg)) = inbox_rx.recv()   => handle_rpc(from, msg),
        Some(cmd)   = command_rx.recv()       => handle_client_commands(batch),  // up to QUORUM_MAX_BATCH
        Some(query) = query_rx.recv()         => handle_client_queries(batch),
        Some(admin) = admin_rx.recv()         => handle_client_admin(admin),
        result = jobs.done()                  => handle_job_result(result),     // a snapshot was written, read or received
        _ = heartbeat_ticker.tick(), if leader => {
            check_quorum();                    // step down if cut off from a majority
            prune_abandoned_requests();        // drop requests whose HTTP caller gave up
            broadcast_append_entries();
        }
        _ = election_sleep, if !leader        => begin_pre_vote(),
    }
    apply_committed_entries();   // last_applied -> commit_index, resolving pending writes
    maybe_snapshot();            // every QUORUM_SNAPSHOT_THRESHOLD applied entries: starts a job
    drive_admin();               // learner catch-up and membership changes
    complete_ready_reads();      // ReadIndex reads whose heartbeat round has been confirmed
    publish_snapshot();          // push state to /health, /metrics and /ws watchers
}
```

The two timer arms are **mutually exclusive by role guard**: leaders send heartbeats and never time out; everyone else times out and never heartbeats. Request deadlines are enforced on the HTTP side, which answers `504` and lets the cluster prune the abandoned request.

### Startup sequence

```mermaid
sequenceDiagram
    autonumber
    participant M as main()
    participant P as Persistence
    participant N as network
    participant C as Cluster
    participant A as Axum API

    M->>M: init tracing (JSON, RUST_LOG)
    M->>M: NodeConfig::from_env() (any bad setting stops the node)
    M->>P: Persistence::open(storage dir)
    P->>P: finish an interrupted compaction, load snapshot, recover WAL (drop a torn tail), load hard state
    P-->>M: Recovered { snapshot, entries, term, voted_for }
    M->>M: load API tokens / TLS certificate if configured
    M->>N: bind :7000, spawn accept loop and one outbound task per member
    M->>C: Cluster::new(...): state machine from snapshot, membership rebuilt from the log
    M->>A: spawn HTTP(S) server on :8000
    M->>C: cluster.run() - enters the event loop as Follower
```

### Write path

A write is acknowledged to the client **only after** it is committed (durable on a majority) **and applied** to the state machine.

```mermaid
sequenceDiagram
    autonumber
    participant Cl as Client
    participant L as Leader (HTTP + Cluster)
    participant F1 as Follower A
    participant F2 as Follower B

    Cl->>L: PUT /kv/foo
    L->>L: batch with other queued writes, append to log (index i, term T)
    L->>L: one WAL append + fsync for the whole batch
    L->>L: park the reply in pending[i] with a deadline
    par replicate
        L->>F1: AppendEntries(prev, entries, leader_commit)
        L->>F2: AppendEntries(prev, entries, leader_commit)
    end
    F1->>F1: log-match check, truncate only on conflict, append + fsync
    F1-->>L: success, match_index = i
    L->>L: advance_commit_index (term T entry on a majority)
    L->>L: apply to KvStore, resolve pending[i]
    L-->>Cl: 200 {"is_leader":true,"applied":true}
    Note over F1,F2: followers learn the new commit index from the next AppendEntries and apply it
```

If the leader loses leadership before entry *i* commits, or the deadline (`QUORUM_REQUEST_TIMEOUT_MS`) passes, the request fails with `503`/`504` and `"outcome_unknown": true`: the entry may still commit later, so the client must not assume it failed.

### Read path

```mermaid
flowchart TD
    R["GET /kv/key"] --> D{"role == Leader?"}
    D -- no --> H["421 / is_leader=false<br/>+ leader_hint"]
    D -- yes --> M{"QUORUM_LOCAL_READS?"}
    M -- "true (opt-in)" --> V["answer from local KvStore<br/>(may be stale after a partition)"]
    M -- "false (default)" --> RI["ReadIndex: read_index = commit_index<br/>tag the read with the next heartbeat round,<br/>shared by all reads waiting for it"]
    RI --> HB["majority acknowledges that round<br/>(proves still leader)"]
    HB --> AP["wait until last_applied >= read_index"]
    AP --> V2["answer: linearizable"]
```

A new leader serves no linearizable reads until its own no-op has committed, because only then does it know the true commit index.

**Reads share heartbeat rounds.** While the newest round is still unproven, reads that arrive wait for the next one, and all of them share it. A round begun for a write or by the heartbeat timer serves them too. Under load the leader therefore sends about one round per round trip, not one per batch of reads.

**Reads from followers.** With `QUORUM_FOLLOWER_READS=true` a follower answers reads as well, and they are just as current. It asks the leader for its commit index; the leader answers once a heartbeat round that began after the question proves that it still leads; the follower answers its clients once it has applied that far. One question covers every read waiting at that moment, and reads that arrive while it is open wait for the next one. A read the follower cannot answer within an election timeout (no answer from the leader, or the follower is too far behind) is redirected to the leader.

- **When it helps:** many reads, few writes, each node on its own server, and a leader that is short of CPU or bandwidth. With each node limited to half a core, read-only throughput rose by 43% in two runs.
- **When it does not:** each such read costs an extra trip to the leader and waits behind the follower's own disk writes. With 10% writes, throughput fell by about 18%, and with all three nodes competing for one laptop's CPU everything got slower. That is why it is off by default: see [docs/benchmarks.md](docs/benchmarks.md#results-reads-spread-over-all-nodes).
- **Turn it on only when every node runs this version or newer.** An older node closes the connection when it is asked.

---

## Raft Implementation

### Role state machine

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> PreCandidate: election timeout
    PreCandidate --> Candidate: pre-vote majority\n(term NOT yet raised)
    PreCandidate --> Follower: hears a current leader
    Candidate --> Candidate: split vote - new term
    Candidate --> Leader: votes from strict majority
    Candidate --> Follower: higher term OR\nAppendEntries from valid leader
    Leader --> Follower: higher term, or\ncheck-quorum fails
```

### Leader election

Implemented in [`raft-core/src/election.rs`](crates/raft-core/src/election.rs).

1. **Pre-vote.** When a follower's election timer fires it first asks the others "*would* you vote for me at term + 1?" without changing its own term. A node that has heard from a leader recently says no. Only with a majority of yeses does it start a real election. A node that was partitioned away therefore cannot come back with a huge term and force the healthy leader to step down.
2. **RequestVote.** The candidate increments its term, votes for itself, **persists** `current_term`/`voted_for`, and asks for votes. A vote is granted only if the candidate's term is current, the voter has not voted for someone else this term, and the candidate's log is **at least as up to date** as the voter's (§5.4.1).
3. **Become leader.** With a strict majority the candidate becomes leader, initialises `next_index`/`match_index`, and appends a **no-op** in its own term.
4. **Check-quorum.** A leader that has not heard from a majority within two election timeouts steps down by itself, so a leader cut off by a partition stops accepting writes it could never commit.

| Cluster size | Majority needed | Failures tolerated |
|---|---|---|
| 1 | 1 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |
| 7 | 4 | 3 |

### Log replication

Implemented in [`raft-core/src/replication.rs`](crates/raft-core/src/replication.rs).

- The leader appends locally, then sends `AppendEntries` built from each follower's `next_index`, carrying `prev_log_index` / `prev_log_term`.
- **Each entry is sent once, in bounded messages.** A message carries about `QUORUM_MAX_APPEND_BYTES` of entries (default 1 MiB; a larger entry goes alone), and at most 4 messages with entries may be unconfirmed by one follower. Each answer lets the next one go at once, so a follower catches up at the speed of its round trips. With the window full, a round sends that follower a message without entries, which still carries the commit index. A lost message leaves a gap: the next message does not match the follower's log, the follower refuses it with its `conflict_index`, and sending starts again from there, with no timers involved.
- The follower accepts only if its log holds an entry at that index with that term (the *log-matching* property, §5.3); otherwise it returns a `conflict_index` so the leader jumps back in one round trip.
- The follower **truncates only on a real conflict**: entries that already match are kept, so a delayed or duplicated request can never delete acknowledged entries. Truncations are mirrored into the WAL.
- Every response **echoes the `match_index` it confirms** and the heartbeat round (`seq`) it answers, so the leader never infers what a response refers to from its own (possibly newer) log tail.
- A heartbeat is just an `AppendEntries` with no entries.

```mermaid
flowchart TD
    A["Follower receives AppendEntries"] --> B{"req.term < current_term?"}
    B -- yes --> R1["Reject with own term<br/>stale leader steps down"]
    B -- no --> C["Adopt term (persisted), follow leader,<br/>reset election timer"]
    C --> D{"log.matches(prev_log_index, prev_log_term)?"}
    D -- no --> R2["Reject with conflict_index"]
    D -- yes --> E["skip matching entries,<br/>truncate at first conflict, append rest, fsync"]
    E --> F["commit_index = min(leader_commit, last new entry)"]
    F --> OK["Reply success + match_index"]
```

### The commit rule (§5.4.2)

A leader may directly commit **only entries from its own current term**. Earlier entries become committed *indirectly* when a current-term entry above them commits.

```rust
// raft-core/src/replication.rs  (inside advance_commit_index)
if log.term_at(candidate) != Some(current_term) {
    continue; // never commit an earlier-term entry directly
}
```

### No-op on election (§8)

The rule above creates a liveness trap: an entry replicated to a majority just before the leader crashes is durable but stranded, and the next leader may not commit it directly. **Every new leader therefore appends a `NoOp` in its own term**; when that commits, everything before it commits too.

```mermaid
sequenceDiagram
    participant OL as Old Leader (term 1)
    participant A as Node A
    participant B as Node B
    participant C as Node C
    Note over OL,C: entry X (term 1) reaches OL, A, B = majority, but commit_index not yet propagated
    OL--xOL: CRASH
    Note over A,C: A wins election, term 2
    A->>A: become_leader(): append NoOp (term 2)
    A->>B: AppendEntries [X, NoOp]
    A->>C: AppendEntries [X, NoOp]
    B-->>A: success
    C-->>A: success
    Note over A: NoOp (term 2) on majority, so commit_index advances past NoOp AND X
```

### Membership changes

Implemented in [`raft-core/src/membership.rs`](crates/raft-core/src/membership.rs), following the single-server approach of Ongaro's dissertation (§4.1).

- A change is an ordinary log entry (`AddNode{id, addr}` / `RemoveNode{id}`) that takes effect **as soon as it is appended**, and is undone if that entry is truncated.
- Only one change may be in flight, and a new leader must commit its no-op before accepting one.
- A new node (started with `QUORUM_JOIN=true`) is first a **learner**: it receives the log (or a snapshot) but counts for nothing. Once it has caught up (`match_index >= commit_index`, within `QUORUM_CATCH_UP_TIMEOUT_MS`) the leader appends `AddNode` and it becomes a voter.
- A leader that removes itself keeps leading until the removal commits, then steps down.
- Removed and not-yet-admitted nodes never campaign, and their vote requests are refused without side effects.

### Snapshots and InstallSnapshot (§7)

After `QUORUM_SNAPSHOT_THRESHOLD` applied entries a node snapshots its state machine (with the membership at that index) and trims its log, keeping `QUORUM_SNAPSHOT_RETAIN` entries behind the snapshot. A leader keeps what its slowest member has not confirmed, with one exception, below. When a follower needs entries the leader has already compacted away, the leader streams the snapshot file in `QUORUM_SNAPSHOT_CHUNK_BYTES` chunks; the follower checks the checksum and the announced index/term, writes it to disk **before** changing any in-memory state, and keeps any log suffix that still matches.

Everything that takes time in proportion to the size of the state runs on a separate thread, so the node keeps sending heartbeats and answering clients meanwhile:

- **Taking a snapshot** freezes the state machine instead of copying it: the writer thread shares the map as it is, new writes are kept aside, and they are folded back in when the file is ready. The finished file waits under a temporary name; the event loop renames it into place and only then trims the log. The file is flushed to disk every 4 MiB, so that the log's own `fsync` never waits behind all of it.
- **Trimming the log** writes what is kept to a new file on the separate thread, while the node goes on appending to the old one. Then the event loop adds the entries that arrived meanwhile and renames the new file into place. If entries of the log were replaced in between, the new file is thrown away and written again.
- **Sending** starts once the file has been checked, read through once with a running checksum. It is then kept open and read a chunk at a time, so the leader never holds the snapshot in memory, and a newer snapshot renamed over it meanwhile does not change what is half sent. The window opens by one chunk with every answer that shows progress, up to 16 chunks or 4 MiB, and falls back to one chunk when nothing has been confirmed for four heartbeats. The follower takes chunks strictly in order and always answers with its position, so a lost chunk is simply sent again from there.
- **Receiving** stores each chunk in `snapshot.<index>-<term>-<size>.part` as it arrives, so the follower does not hold the snapshot in memory either. The file outlives a restart: a node that is stopped or crashes part way through carries on from what it has, and a new transfer of the same snapshot (after the leader restarts, or from a new leader) carries on from it too, if its first chunk matches the stored header, which holds the payload's checksum. Anything else starts over. Every case is safe, because the whole file is checked against its checksum before it is used.
- **Installing** checks the file all the way through, then decodes it from disk, on the separate thread; the checked file is renamed into place. Loading the snapshot at startup reads the file the same way. The follower answers "all of it is here, not installed yet" until the event loop has put it in place, then tells the leader at once. If the log overtook the snapshot meanwhile, or the node was elected leader, the snapshot is dropped.

**A dead member does not make the log grow for ever.** Once a member has not answered for five maximum election timeouts (10 s by default) and more than `QUORUM_MAX_LAG_BYTES` of log (64 MiB by default) is being kept only for it, the leader logs a warning and trims the log anyway. When the member comes back it is sent the snapshot, then the entries after it. A short outage costs no snapshot. The log is also kept if the snapshot is over the 256 GiB transfer limit. No snapshot is read into memory for a member that is not answering. `quorum_peer_log_given_up{peer}` shows it in `/metrics`.

**Nor does a slow one.** A member that answers, but cannot keep up with the writes, is sent a snapshot instead of the log once the log kept for it is over `QUORUM_MAX_LAG_BYTES` **and larger than the snapshot**: from there on the snapshot is the shorter way, so the switch never costs the member time. A transfer that has begun is always finished, and the log after that snapshot is kept meanwhile, so the log is limited to that size plus what is written during one transfer. `quorum_peer_outrun_total{peer}` counts how often it happens; a member for which it keeps rising is too slow for the cluster's writes. While a member holds the log back, the log file is rewritten only when at least half as many entries can go as stay, so its answers do not slow the writes down: see [docs/benchmarks.md](docs/benchmarks.md#results-a-member-on-a-slow-link).

With 100 MB of state the slowest write while a snapshot is taken went from about 3 s (long enough to lose the leader) to under 0.2 s: see [docs/benchmarks.md](docs/benchmarks.md#results-writes-during-a-snapshot).

### Timing parameters

| Parameter | Value | Where | Rationale |
|---|---|---|---|
| Election timeout | random 1–2 s (`QUORUM_ELECTION_TIMEOUT_MS` to 2×) | `ElectionTimeoutConfig::from_min` | Must stay well above the slowest `fsync` on the machine (see [bugs](#bugs-this-project-found-and-fixed)) |
| Heartbeat interval | election timeout / 4 (250 ms by default), or `QUORUM_HEARTBEAT_MS` | `heartbeat_interval` | At most half the minimum election timeout (checked at startup) |
| Check-quorum window | 2 × election timeout | `Cluster::check_quorum` | A cut-off leader steps down |
| Request deadline | 3 s (`QUORUM_REQUEST_TIMEOUT_MS`) | `config.rs` | Then `504` with `outcome_unknown` for writes |
| Peer reconnect backoff | 500 ms fixed | `network.rs` | Nodes can start in any order |
| Max frame size | 64 MiB | `transport::codec` | A corrupt length prefix cannot cause unbounded allocation |
| Test clusters | 1–2 s, like the node; 150–300 ms in the simulation | `common::real_time_elections`, `TestCluster::start_simulated` | A test cluster's nodes share one thread, so a slow `fsync` delays every heartbeat; virtual time has no such stall |

### RPC message reference

All inter-node traffic is a single enum, `RpcMessage`. Variants are only ever **appended**: a variant's position is part of the wire encoding, pinned by a codec test, and every node in a cluster must run the same build.

| Variant | Direction | Purpose |
|---|---|---|
| `Hello(NodeId)` | dialer → acceptor, first frame only | Identity (raw TCP carries none) |
| `RequestVote` / `RequestVoteResponse` | candidate ↔ voters | §5.2 elections |
| `ReadIndex` / `ReadIndexResponse` | follower ↔ leader | Asks for the commit index, for reads the follower answers |
| `AppendEntries` / `AppendEntriesResponse` | leader ↔ followers | Replication, heartbeats, ReadIndex rounds (`seq`) |
| `PreVote` / `PreVoteResponse` | pre-candidate ↔ voters | Elections that do not raise the term |
| `InstallSnapshot` / `InstallSnapshotResponse` | leader ↔ lagging follower | Chunked snapshot transfer |

### Paper-to-code map

| Reference | Concept | Code |
|---|---|---|
| §5.1 | Terms, roles, step-down on higher term | `state.rs`, `Cluster::step_down` |
| §5.2 | Randomized election timeouts, vote counting | `election.rs` |
| §5.3 | Log replication, log matching, conflict handling | `replication.rs`, `log.rs` |
| §5.4.1 | Election restriction (up-to-date log) | `election.rs::handle_request_vote` |
| §5.4.2 | Commit only current-term entries directly | `replication.rs::advance_commit_index` |
| §5.6 / §7 | Log compaction, snapshots, InstallSnapshot | `storage/snapshot.rs`, `persistence.rs`, `snapshot_transfer.rs` |
| §8 | Leader no-op on election | `Cluster::become_leader`, `Command::NoOp` |
| Dissertation §4.1 | Single-server membership changes, learners | `membership.rs` |
| Dissertation §3.10 | Leadership transfer when the leader stops | `election.rs::choose_transfer_target`, `Cluster::begin_handover`, `take_over` |
| Dissertation §6.4 | Linearizable reads (ReadIndex) | `Cluster::handle_client_queries`, `complete_ready_reads` |
| Dissertation §9.6 | Pre-vote, check-quorum | `election.rs::handle_pre_vote`, `Cluster::check_quorum` |

---

## Storage and Durability

All state lives under `QUORUM_STORAGE_DIR`, owned by the `Persistence` facade in [`storage/src/persistence.rs`](crates/storage/src/persistence.rs).

| State | File | Persisted when |
|---|---|---|
| Log entries | `wal.log` | Before a leader counts an entry or a follower acknowledges it |
| `current_term`, `voted_for` | `hard.state` | Before any vote is granted or any message at a new term is answered |
| State machine + membership | snapshot file | Every `QUORUM_SNAPSHOT_THRESHOLD` applied entries, or when a snapshot is installed |
| `commit_index`, `last_applied` | – | Volatile, per the paper; rebuilt from the snapshot and the leader |

### WAL record format and recovery

```text
 header (once):  "QWAL" │ version: u32 = 2
 ┌─────────────┬──────────────────┬─────────────────┬─────────────────────────────────────────────┐
 │ length: u32 │ CRC-32 of length │ CRC-32 of entry │         LogEntry { term, index, command }    │  ... repeated
 └─────────────┴──────────────────┴─────────────────┴─────────────────────────────────────────────┘
 all integers little-endian
```

Entries, snapshots and messages are written with the small [`encoding`](crates/encoding/src/lib.rs) crate: fields in order,
numbers little-endian at their full width, lengths as `u64`, enum variants as a `u32` index. These are the bytes the
`bincode` 1 library wrote before; [recorded ones](crates/storage/src/formats.txt) are compared in the tests.


- **Group commit:** a batch of up to `QUORUM_MAX_BATCH` entries is written and made durable with **one** `fsync`.
- **Checksums:** every record carries a CRC-32 of its entry, and its length has a CRC-32 of its own. A damaged length could otherwise pass for a crash: pointing past the end of the file, it would look like an unfinished write, and recovery would cut off every record after it.
- **Torn tail:** the end of the last write, cut short by a crash, is dropped on recovery (it was never acknowledged): a record that runs past the end of the file, or one that fails its checksum where the rest of the file, from a 512-byte sector boundary on, was never written (reads as zeros).
- **Corruption stops the node:** any other checksum mismatch, or an entry that does not decode, refuses startup with the byte offset and the last good index, and leaves the file untouched for inspection. Replace the node (remove it, add a new one) or restore its data directory.
- **A damaged header stops the node** too: a file that is neither a version 2 log nor a plausible version 1 file is left as it is.
- **Version 1 files** (no header, `[length][entry]` records, from older builds) are still read, and rewritten in version 2 the first time the node opens them. A version 2 file is not readable by older builds.
- **Truncation and compaction** rewrite through a temp file + `fsync` + atomic rename + `fsync` of the directory (Unix), so a crash leaves either the old or the new file, never a hybrid, and nothing acknowledged after the rename can be lost with it.
- **Gaps are errors:** recovery refuses a log that does not start right after the snapshot or has holes.

### Keys and values on the disk

By default a node holds all keys and values in memory. With `QUORUM_DATA=disk` it holds them in a file, `data-*.redb`, a
B-tree written by [redb](https://github.com/cberner/redb), and needs memory only for a cache and for what was written
last.

- **The file is always the state at one entry of the log**, the last **checkpoint**, with the sessions, the clock and the
  membership at that entry. What was written since is in memory, and in the log.
- **A checkpoint** takes the place of a snapshot: after `QUORUM_SNAPSHOT_THRESHOLD` entries, 64 MiB of writes or a
  minute, another thread writes the changes to the file in one transaction, which a crash cannot cut in half. Only then is the log before
  it trimmed. If the disk cannot keep up and 128 MiB are waiting, the node takes no more writes until there is room.
- **Memory:** the cache and up to about 600 MB for what was written last (it is in the log and in the state) and for
  messages, however much data there is. Give a node 1 GB or more. Measured with 3 GB of data and nodes limited to 1 GB:
  [docs/benchmarks.md](docs/benchmarks.md#results-more-data-than-memory).
- **Disk:** the file was about twice as large as the data in that test. Keys written in no particular order touch pages all over the file, so a checkpoint writes several times what
  it saves, and the smaller the values the more. What limits steady writing is the number of operations the disk can do.
- **A start reads no data**, only the log since the last checkpoint. That does not depend on how much data there is.
- **Reads** look at the newest writes first and then at the file, on another thread. A read sees the state as it was when
  it began, whatever a checkpoint does meanwhile.
- **A follower that is too far behind** is sent an ordinary snapshot, written from the last checkpoint while later ones go
  on. It fills a new file from it and then changes over in one step.
- **While a node is being sent a snapshot** the leader keeps its log for it, and with much data that takes long. Once the
  log takes more than 192 MiB of memory, its oldest part is read from files (`stored-*.entries`) instead. So what is
  written meanwhile takes room on the disk, not in memory.
- **Which file counts** is written in the snapshot file, in place of a state. So the change from memory to the disk or back
  happens at a restart with the other setting, and either happens or does not. A build that does not know the setting
  refuses to start on such a directory.
- **Damage:** every value has a CRC-32 that is checked when it is read; a mismatch stops the node. Damage to the structure
  of the file or to a key is not always noticed by a read. `QUORUM_CHECK_DATA=true` compares the whole file with its
  checksums at startup, which takes as long as reading all of it.

### Snapshot file format

```text
 "QSNP" magic │ format version (5 or 6) │ payload length │ CRC-32 │ metadata { last_included_index,
                                                                         last_included_term, membership }, state
```

`state` is the key-value data, since version 2 the client session table, since version 3 the state machine's clock and
each session's time of last use, since version 4 each session's refused transactions, since version 5 when each
key expires, and since version 6 the [cluster version](docs/upgrading.md#the-cluster-version). Version 6 is only written
once the cluster version is 1 or more, so that until then older builds can read it. Version 1 files still load (as no
sessions), version 2 files as sessions with no time yet, version 3 files as sessions with nothing refused, and version 4
files as keys that do not expire.
An unknown version, bad magic, truncation, a checksum mismatch or bytes left over after the state (a damaged version number) is an error, never "no snapshot". The snapshot is saved durably **first**, and only then is the WAL trimmed; an interrupted compaction is finished on the next start.

---

## Networking and Wire Protocol

### Frame layout

```text
 ┌──────────────────┬──────────────────────────────┐
 │ length: u32 (LE) │ RpcMessage                   │
 └──────────────────┴──────────────────────────────┘
   max 64 MiB: larger claimed lengths return FrameTooLarge immediately
```

### Connection topology

Each node **dials every peer** and **accepts every peer's dial**, so there are two TCP connections between any two nodes, one per direction. A node sends everything for a peer, requests and responses alike, over its own outbound connection; inbound connections are read-only. The first frame on a connection must be `Hello`: the node's id, and which [cluster versions](docs/upgrading.md#the-cluster-version) it supports and agrees to. Dialers reconnect every 500 ms, so nodes can start in any order; one attempt lasts at most 2 s. `TCP_NODELAY` is set on both sides. A connection on which nothing has been confirmed for 5 s is given up and made again (Linux; elsewhere the system decides, on Windows after about 20 s): otherwise a node cut off for a minute would stay out of reach for much longer than the cut.

With the `QUORUM_PEER_TLS_*` settings every one of these connections is **mutual TLS** (ALPN `quorum-raft/1`): the dialer verifies the peer's certificate against the cluster CA, the host it dialed and the node id it expects, the acceptor requires a certificate from the same CA, and only then is `Hello` read, which must name the node the certificate is for. A message naming another node as its sender is dropped. See [docs/security.md](docs/security.md#mutual-tls-for-the-peer-raft-port).

---

## HTTP API Reference

Every node serves the same API on `QUORUM_METRICS_ADDR` (default `:8000`; `18001`–`18005` on the host in Docker Compose).

| Method | Path | Role needed* | Description |
|---|---|---|---|
| `GET` | `/kv/{key}` | read | Read a value (linearizable by default) |
| `GET` | `/kv?prefix=user/` | read | List keys by prefix, in order, a page at a time |
| `PUT` | `/kv/{key}` | write | Write a value. Replicated, committed, then applied before the response |
| `DELETE` | `/kv/{key}` | write | Delete. Same commit path as `PUT` |
| `POST` | `/transactions` | write | Several writes that take effect together, if every check holds |
| `POST` | `/sessions` | write | Open a client session for exactly-once writes: `{"client_id": 42, ...}` |
| `POST` | `/admin/members` | admin | Add a node: `{"id": 4, "addr": "host:7000"}` |
| `DELETE` | `/admin/members/{id}` | admin | Remove a node |
| `GET` | `/admin/backup` | admin | Download a backup of everything (from the leader) |
| `GET` | `/health` | open** | This node's state as JSON |
| `GET` | `/metrics` | open** | Prometheus text format |
| `GET` | `/ws` | open** | WebSocket: the `/health` document pushed on every change |
| `GET` | `/dashboard` | open | Live cluster view in the browser |

\* Only when API tokens are configured (`QUORUM_TOKENS_FILE`). \*\* Protected too with `QUORUM_AUTH_PROTECT_OBSERVABILITY=true`.

### Keys and values

- **Keys**: non-empty, at most 512 bytes, no control characters, not `.` or `..`. Percent-encode them in the URL. A bad key is `400`.
- **Values** are binary-safe, at most `QUORUM_MAX_VALUE_BYTES` (1 MiB default, 16 MiB max; larger is `413`, nothing logged).
  - `PUT` with `Content-Type: application/octet-stream`: the body is the value.
  - `PUT` with `Content-Type: application/json`: `{"value": "text"}` or `{"value_b64": "..."}` (exactly one).
  - `GET` returns JSON `{is_leader, answered, found, value, value_b64, leader_hint}`; `answered` is `true` whenever there is an answer, from the leader or (with `QUORUM_FOLLOWER_READS`) a follower, whose answers also carry the header `Quorum-Answered-By: follower`; `value` is `null` when the bytes are not UTF-8, `value_b64` is always exact. Send `Accept: application/octet-stream` to get the raw bytes.

### Listing keys

`GET /kv` lists keys in byte order. Every part of the query may be left out:

| Query | Meaning |
|---|---|
| `prefix=user/` | Only keys that start with this |
| `limit=100` | At most this many keys: 100 if left out, 1000 at most |
| `after=user/42` | Only keys after this one: the `next` of the page before |
| `values=false` | Keys only |

```json
{ "is_leader": true, "answered": true, "leader_hint": null, "next": "user/2",
  "keys": [ { "key": "user/1", "value": "ada", "value_b64": "YWRh" },
            { "key": "user/2", "value": "bob", "value_b64": "Ym9i", "expires_at_ms": 1767225600000 } ] }
```

`next` is `null` on the last page. A page also ends once it holds about 1 MiB, so it can be shorter than `limit`; only
`next` says whether there is more. A listing is as current as a read of one key and is answered by followers too
(`QUORUM_FOLLOWER_READS`). **A page is one moment**: a transaction shows in it as a whole or not at all. Writes may come
between two pages.

### Keys that expire

A `PUT` with the header `Quorum-Ttl-Ms: 30000`, or a write in a transaction with `"ttl_ms": 30000`, makes a key that is
deleted by itself after that time (1 second to 10 years). The last write decides: a new time to live starts again, a
write without one keeps the key for good. With a check that the key does not exist this makes a lock that frees itself
when its holder dies.

The leader's clock decides when the time has come, and the leader then logs an entry that removes the key. So a key goes
at the same place in the log on every node, whatever their clocks say, and no two reads disagree about it. What follows:

- A key goes a little late, normally within a heartbeat and a round trip, and later while the cluster has no leader.
- After a change of leader the time is off by as much as the two leaders' clocks differ. Keep the clocks in step (NTP), and
  do not let anything rest on a key being there until the last moment: a holder of a lock should stop well before.
- One entry removes at most 1000 keys, so many that expire at once do not stop the node.
- A restored backup holds the keys it had, and those whose time has passed go at once.

`quorum_keys`, `quorum_keys_expiring` and `quorum_keys_expired_total` are in `/metrics`. **Write the first key with a time
to live only once every node runs a version that knows them.** An older node stops when it meets one.

### Transactions (compare-and-set, several keys at once)

`POST /transactions` takes checks and writes. If every check holds, all the writes are made; otherwise none is:

```json
{ "checks": [ { "key": "alice", "value": "100" }, { "key": "bob", "value": "20" }, { "key": "receipt-7", "exists": false } ],
  "writes": [ { "key": "alice", "value": "90" }, { "key": "bob", "value": "30" }, { "key": "receipt-7", "value": "10" } ] }
```

- A **check** gives a key and one of `value` / `value_b64` (it holds exactly this) and `exists` (`true` or `false`). `checks` may be left out.
- A **write** gives a key and one of `value` / `value_b64` and `"delete": true`. Each key can be written once. With a value it may have a `ttl_ms`, see [Keys that expire](#keys-that-expire).
- Compare-and-set is one check and one write of the same key.
- When a check fails the answer is `409` with `failed_check` (its position, from 0) and `key`. Read the keys again and decide anew.
- At most 128 checks and writes together, and `QUORUM_MAX_VALUE_BYTES` for all keys and values together, compared ones included.

A transaction is one log entry, applied in one step. Its checks are made at its place in the log, so every node decides the
same and no other write comes between a check and the writes. No read ever sees some of the writes without the others.
Reading several keys takes several requests, unless they share a prefix and fit in one page, and a transaction may be made
between two of them: check every key the decision rests on. A check compares values, so it does not notice one that changed and changed back; where that matters,
keep a counter in the value.

**Use a session for transactions with checks.** If the answer is lost outside one, sending the transaction again can say
`409` although the first copy went through: its own writes are what the check met. In a session the cluster remembers what
it decided, and a second copy gets the first answer, also when that was `409` and the check would hold by now.

**Send the first transaction only once every node runs a version that knows them.** An older node stops when it meets one.

### Client sessions (exactly-once writes)

A write whose answer is lost (a timeout, a leader that crashed) may or may not have been applied. Sending it again
blindly can put an old value back on top of a newer one. Client sessions (Raft dissertation §6.3) make the retry safe:

1. `POST /sessions` opens a session; its `client_id` is the log index of the entry that opened it, so every node agrees on it.
2. Each `PUT`, `DELETE` and transaction carries three headers: `Quorum-Client-Id`, `Quorum-Seq` (1, 2, 3, ... per write; a retry
   sends the **same** number), and `Quorum-First-Unanswered` (the lowest number the client still has no answer for,
   so the cluster can forget everything below it).
3. A copy of a write that was already applied answers `200` with `"applied": true, "duplicate": true` and changes nothing.

The session table is part of the replicated state machine: it is decided identically on every node, survives a change of
leader, and travels in snapshots. Writes from one session may be
in flight together and commit in any order. The cluster keeps at most 50,000 sessions (the least recently used is
evicted; a write in an evicted session is `410`) and at most 4,096 unacknowledged writes per session (`429`).

**Idle sessions** are closed after `QUORUM_SESSION_TIMEOUT_SECS` without a write (off by default; 60 s to 30 days). The
node that accepts a session request stamps it with its clock and that limit before it goes into the log (a `Timed`
entry), and the state machine keeps a clock that is the latest stamp it has applied. A session is closed when that clock
is more than the limit past the session's last use; the check runs at most once per second of log time. So time comes
from the log, never from the applying node's clock: every node closes the same sessions at the same entry, a restart or a
snapshot changes nothing, and a new leader whose clock is behind cannot move the clock back. A write in a closed session
is `410`, like one in an evicted session, and the SDK reports `ClientError::SessionExpired`. Sessions from before this
existed start counting their idle time at the first stamped entry. `quorum_client_sessions` and
`quorum_client_sessions_expired_total` are in `/metrics`.

**Turn it on only once every node runs a version that knows `Timed` entries.** An older node cannot read one and would
skip it, so its data would no longer match the others'. A leader's clock that jumps far ahead closes every session idle
for longer than the limit from that jumped time; the limit is the margin.

### Response shapes

```json
// GET /kv/demo on the leader
{ "is_leader": true,  "answered": true,  "found": true,  "value": "quorum-works", "value_b64": "cXVvcnVtLXdvcmtz", "leader_hint": null }
// GET /kv/demo on a follower
{ "is_leader": false, "answered": false, "found": false, "value": null, "value_b64": null, "leader_hint": 5 }
// PUT / DELETE
{ "is_leader": true,  "applied": true,  "leader_hint": null }
{ "is_leader": true,  "applied": true,  "leader_hint": null, "duplicate": true }   // a retried session write
// POST /transactions with a check that does not hold (409)
{ "error": "the check on key \"bob\" did not hold; nothing was written", "outcome_unknown": false,
  "is_leader": true,  "applied": false, "failed_check": 1, "key": "bob" }
// POST /sessions
{ "is_leader": true,  "applied": true,  "leader_hint": null, "client_id": 42 }
{ "is_leader": false, "applied": false, "leader_hint": 5 }
```

Always check `is_leader` first (for a read, `answered`): a follower answers `200` with a redirect hint, not an error.

`GET /health` (abridged):

```json
{
  "node_id": 3, "role": "Leader", "current_term": 4,
  "commit_index": 17, "last_applied": 17, "log_len": 17, "leader_hint": 3,
  "members": [1, 2, 3], "learners": [],
  "snapshot_index": 0, "log_base": 0, "snapshots_taken": 0, "snapshots_installed": 0,
  "elections_started": 1, "leader_elections_won": 1, "leadership_lost": 0,
  "wal_syncs": 12, "dropped_messages": 0,
  "peers": [ { "id": 1, "match_index": 17, "next_index": 18, "...": "..." } ]
}
```

### Status codes

| Code | When | `outcome_unknown` |
|---|---|---|
| `200` | Success, including "not the leader" redirects | – |
| `400` | Bad key, malformed body, or incomplete session headers | – |
| `401` / `403` | Missing or wrong token / role too low | – |
| `409` | A check of a transaction did not hold, nothing written; membership change refused (another in flight, unknown node, ...), nothing logged; or a backup is already being taken | – |
| `413` | Value, or all keys and values of a transaction together, larger than `QUORUM_MAX_VALUE_BYTES` | – |
| `410` | Session write naming a session the cluster does not have (never opened, or closed for being idle or to make room); nothing applied | – |
| `415` | `PUT` or transaction with an unsupported `Content-Type` | – |
| `421` | Raw (`application/octet-stream`) read, or a backup, asked of a follower | – |
| `429` | The session holds 4,096 unacknowledged writes; nothing applied | – |
| `500` | A backup could not be written, for example because the disk is full; the node carries on | – |
| `503` | Overloaded (`Retry-After` set) or new leader not ready | `false` |
| `503` | Leadership lost, or the node stopped, while the write was pending | `true` |
| `504` | Deadline passed | `true` for writes, `false` for reads |

### Examples

<details open>
<summary><b>curl</b></summary>

```bash
# who is the leader?
for p in 18001 18002 18003 18004 18005; do curl -s localhost:$p/health | jq -c '{node_id,role,current_term}'; done

curl -s -X PUT localhost:18005/kv/demo -H 'content-type: application/json' -d '{"value":"quorum-works"}'
curl -s localhost:18005/kv/demo
curl -s -X PUT localhost:18005/kv/blob --data-binary @photo.jpg -H 'content-type: application/octet-stream'
curl -s localhost:18005/kv/blob -H 'accept: application/octet-stream' -o copy.jpg
curl -s -X DELETE localhost:18005/kv/demo
# the first ten keys that start with "d"
curl -s 'localhost:18005/kv?prefix=d&limit=10'
# a key that is gone after a minute
curl -s -X PUT localhost:18005/kv/session-1 --data 'x' -H 'content-type: application/octet-stream' -H 'quorum-ttl-ms: 60000'
# take a lock for 30 seconds, if nobody holds it
curl -s -X POST localhost:18005/transactions -H 'content-type: application/json' \
  -d '{"checks":[{"key":"lock","exists":false}],"writes":[{"key":"lock","value":"me","ttl_ms":30000}]}'
```

</details>

<details>
<summary><b>PowerShell</b></summary>

```powershell
Invoke-RestMethod http://localhost:18001/health

Invoke-RestMethod -Method Put -Uri "http://localhost:18005/kv/demo" `
  -ContentType "application/json" -Body '{"value":"quorum-works"}'

Invoke-RestMethod http://localhost:18005/kv/demo
```

</details>

---

## Configuration

Nodes are configured purely through environment variables, so a `docker-compose` `environment:` block is a complete node definition. Any invalid value stops the node at startup; nothing silently falls back to a default.

| Variable | Default | Description |
|---|---|---|
| `QUORUM_NODE_ID` | **required** | Unique, stable `u32` id. Must not change across restarts |
| `QUORUM_LISTEN_ADDR` | `0.0.0.0:7000` | Raft RPC listener (peer to peer) |
| `QUORUM_METRICS_ADDR` | `0.0.0.0:8000` | HTTP API, metrics, WebSocket and dashboard |
| `QUORUM_PEERS` | *(empty = single node)* | `id=host:port,...` of the **other** members, Raft ports |
| `QUORUM_STORAGE_DIR` | `./data` | WAL, hard state and snapshots. Locked while the node runs: a second node on the same directory refuses to start |
| `QUORUM_JOIN` | `false` | `true` for a node being added to a running cluster |
| `QUORUM_ELECTION_TIMEOUT_MS` | `1000` | 50–60000. Followers wait this to 2× this; heartbeat is a quarter of it unless `QUORUM_HEARTBEAT_MS` is set |
| `QUORUM_HEARTBEAT_MS` | *(timeout / 4)* | How often a leader contacts its followers: 10 up to half the election timeout, so a follower hears from its leader at least twice before it gives up on it |
| `QUORUM_REQUEST_TIMEOUT_MS` | `3000` | Deadline for a client request (admin requests get 10×) |
| `QUORUM_LOCAL_READS` | `false` | `true` = fast but possibly stale reads, skipping ReadIndex |
| `QUORUM_FOLLOWER_READS` | `false` | `true` = this node answers linearizable reads while it is a follower. Not together with `QUORUM_LOCAL_READS`; only once every node runs a version that has it |
| `QUORUM_CHANNEL_CAPACITY` | `1024` | Size of every internal queue |
| `QUORUM_MAX_BATCH` | `128` | Most requests per WAL `fsync` |
| `QUORUM_MAX_APPEND_BYTES` | `1048576` | About how many bytes of entries one `AppendEntries` carries (max 32 MiB) |
| `QUORUM_MAX_VALUE_BYTES` | `1048576` | Largest value accepted (max 16 MiB) |
| `QUORUM_CATCH_UP_TIMEOUT_MS` | `20000` | How long a joining learner may make no progress before the attempt is given up |
| `QUORUM_SNAPSHOT_THRESHOLD` | `10000` | Snapshot after this many applied entries (`0` disables) |
| `QUORUM_SNAPSHOT_RETAIN` | `1000` | Log entries kept behind a snapshot |
| `QUORUM_DATA` | `memory` | `disk` keeps the keys and values in a file, for more data than fits in memory. May differ from node to node and change at a restart |
| `QUORUM_DISK_CACHE_BYTES` | `268435456` | With `QUORUM_DATA=disk`: the most memory used to hold parts of that file (at least 8 MiB) |
| `QUORUM_CHECK_DATA` | `false` | With `QUORUM_DATA=disk`: `true` = compare the whole file with its checksums at startup |
| `QUORUM_MAX_CLUSTER_VERSION` | *(newest)* | Keeps the whole cluster at this version, so that after an upgrade every node can still go back; see [docs/upgrading.md](docs/upgrading.md) |
| `QUORUM_MAX_LAG_BYTES` | `67108864` | Most log a leader keeps for a member that has stopped answering, or that answers but is too slow (then at least the size of the snapshot), before trimming it anyway (`0` = no limit) |
| `QUORUM_SNAPSHOT_CHUNK_BYTES` | `65536` | Size of each InstallSnapshot chunk |
| `QUORUM_SESSION_TIMEOUT_SECS` | `0` (off) | Close client sessions unused for this long (60 s to 30 days); every node must run this version first |
| `QUORUM_TOKENS_FILE` | *(off)* | API token file; see [Security](#security) |
| `QUORUM_AUTH_PROTECT_OBSERVABILITY` | `false` | Require a `read` token for `/health`, `/metrics`, `/ws` |
| `QUORUM_TLS_CERT_FILE` / `QUORUM_TLS_KEY_FILE` | *(off)* | PEM certificate chain and key; both or neither |
| `QUORUM_PEER_TLS_CA_FILE` / `QUORUM_PEER_TLS_CERT_FILE` / `QUORUM_PEER_TLS_KEY_FILE` | *(off)* | Mutual TLS on the Raft port: cluster CA, node certificate, key; all three or none |
| `QUORUM_TLS_RELOAD_SECS` | `10` | How often the TLS files are checked for changes (`0` = only at startup, max a day) |
| `RUST_LOG` | `info` | `tracing` filter; logs are JSON |

```text
QUORUM_PEERS="2=node2:7000,3=node3:7000,4=node4:7000,5=node5:7000"
              └┬┘ └───┬───┘
            peer id  host:raft-port
```

Until a node has taken its first snapshot, its `QUORUM_PEERS` must not change between restarts: it is the base that the log's membership entries build on. After that, membership comes from the snapshot.

---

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

Expect **1033 tests** (6 more on Linux, 4 on macOS). `QUORUM_TEST_DATA=disk cargo test -p node --tests` runs the cluster tests with every node's data on the disk. [`.cargo/config.toml`](.cargo/config.toml) runs two test binaries' tests at a time because every cluster test runs real nodes with real timers; `RUST_TEST_THREADS=8 cargo test` overrides it on a fast machine.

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

This port layout matches what the [chaos CLI](#chaos-testing-cli) expects (API `8001–8003`, Raft `7001–7003`). Run each in its own terminal:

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
- **Upgrading without downtime:** replace one node at a time, the leader last, and wait until each has caught up (`last_applied` in `/health`) before the next. Old and new builds work side by side meanwhile, and can go back until the last one is upgraded: [docs/upgrading.md](docs/upgrading.md).
- `docker compose down -v` removes the containers **and** the data volumes.
- **Peer mutual TLS:** `cargo run -p certgen -- cluster --nodes 5 --out certs`, then `docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d --build`. Each node gets the CA certificate and its own certificate and key (never the CA key).
  Run end to end: the nodes log `mutual TLS is on for the Raft peer port`, and kill, pause and partition behave as
  without TLS. A node given a certificate from another CA is shut out while the other four carry on, and the logs say
  why in words: the node that checks a certificate logs `its certificate is not signed by this cluster's CA`, the node
  that was refused logs `it rejected this node's certificate (...); most likely the two nodes do not share a cluster CA`.

---

## Rust Client SDK

`QuorumClient` hides leader discovery and retries.

```rust
use client::{ClientConfig, Committed, QuorumClient, Transaction};
use std::collections::HashMap;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes = HashMap::from([
        (1, "127.0.0.1:18001".to_string()),
        (2, "127.0.0.1:18002".to_string()),
        (3, "127.0.0.1:18003".to_string()),
    ]);

    let db = QuorumClient::with_config(nodes, ClientConfig::default());
    // Optional: .with_token("...")? and .with_tls(Some(ca_pem))?

    db.put("greeting", "hello").await?;
    assert_eq!(db.get("greeting").await?, Some("hello".to_string()));
    db.put_bytes("blob", [0u8, 159, 146, 150]).await?;
    db.delete("greeting").await?;

    // A session makes it safe to ask again when an answer is lost.
    db.open_session().await?;
    // Sets the key only if it does not exist yet; false if it does.
    let first = db.compare_and_set("visits", None, "1").await?;
    println!("first visit: {first}");
    let transfer = Transaction::new()
        .if_absent("receipt-7")
        .put("alice", "90")
        .put("bob", "110")
        .put("receipt-7", "10");
    if let Committed::Conflict { key } = db.commit(transfer).await? {
        println!("nothing was written, because of {key}");
    }
    db.put_expiring("online/ada", "1", Duration::from_secs(30)).await?;
    for entry in db.list("online/").await? {
        println!("{} is online", entry.key);
    }
    println!("members: {:?}", db.members().await?);
    Ok(())
}
```

A runnable tour lives in [`crates/client/examples/smoke.rs`](crates/client/examples/smoke.rs) (`QUORUM_NODES=1=host:port,... cargo run -p client --example smoke`).

| Behaviour | Detail |
|---|---|
| Sticky leader | The last confirmed leader is tried first |
| Nodes that are gone | A machine without power refuses nothing, it just never answers. If an answer takes long the client asks the node whether it is there, gives it up after 2 s (`unresponsive_after`) and tries it last for 5 s |
| Untrusted hints | A `leader_hint` naming a node not in the client's map is ignored, not followed |
| Retries | `503` busy is retried with exponential backoff and jitter (`initial_backoff` 50 ms, `max_backoff` 2 s, `Retry-After` honoured), up to `max_attempts` (5) |
| Sessions | `open_session()` numbers every later `put`, `delete` and `commit`; a write whose outcome is unknown is then resent and applied once. `ClientError::SessionExpired` if the cluster evicted the session |
| Transactions | `commit` and `compare_and_set`. A check that does not hold is an answer (`Committed::Conflict`, `false`), not an error. Outside a session a transaction with checks is never resent, whatever `retry_unknown_writes` says |
| Listing | `list(prefix)` reads every page, `list_page` one. Read from any node like `get` with `read_from_any_node` |
| Expiry | `put_expiring`, also in a `Transaction`. A time to live the server would refuse is `ClientError::InvalidTtl` and nothing is sent |
| Unknown outcomes | Without a session, a write whose outcome is unknown is **not** replayed (it could overwrite a newer write) and returns `ClientError::OutcomeUnknown`; `retry_unknown_writes: true` opts in. Running out of retries after a possibly applied copy is still `OutcomeUnknown`, never "nothing applied" |
| Reads | Go to the leader. `read_from_any_node: true` spreads them over all nodes (started with `QUORUM_FOLLOWER_READS=true`); a node that does not answer one is left out for 5 s and the read goes to the leader |
| Keys | Validated with the server's own rules and percent-encoded |
| Values | Bytes end to end; `get()` on non-UTF-8 data returns `ClientError::NotUtf8`, never a lossy string |
| Auth / TLS | `with_token` (redacted in `Debug`), `with_tls` (HTTPS only, optional private CA) |
| Timeout | 5 s per HTTP request (`request_timeout`) |

---

## The Demo: Killing the Leader

The point of the project is watching a cluster survive a real crash. [`scripts/demo.ps1`](scripts/demo.ps1) does all of it:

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

---

## Security

Full details in [docs/security.md](docs/security.md).

- **API tokens** (`QUORUM_TOKENS_FILE`): one `<role> <token>` per line, roles `read` < `write` < `admin`. Tokens are compared in constant time, never logged, never in `Debug` output. Unclassified routes need `admin` (fail closed). A missing or malformed token file stops the node; auth is never silently off.
- **TLS for the HTTP API** (`QUORUM_TLS_CERT_FILE` + `QUORUM_TLS_KEY_FILE`): rustls with the `ring` provider, TLS 1.2 and 1.3, handshakes in their own tasks with a cap on pending handshakes and a timeout. A misconfiguration stops the node; it never falls back to plain HTTP. The node warns if tokens are on without TLS.
- **Mutual TLS on the Raft port** (`QUORUM_PEER_TLS_CA_FILE` + `QUORUM_PEER_TLS_CERT_FILE` + `QUORUM_PEER_TLS_KEY_FILE`): every peer connection is TLS, and both ends must hold a certificate from the cluster CA (the dialer also checks the name it dialed). A node without one, or with one from another CA, is refused before any Raft message is read. Each certificate is one node's (`URI:urn:quorum:node:<id>`, which certgen adds): one node cannot pass for another, and a node started with another node's certificate stops. Node certificates need both `serverAuth` and `clientAuth`. All three settings or none; a mistake stops the node.
- **Certificates replaced without a restart** (`QUORUM_TLS_RELOAD_SECS`, default 10 s): changed files are loaded and used for new connections; peer connections are made again under the new CA file, so a whole cluster can move to a new CA while it runs. Files that cannot be used (half written, mismatched, another node's) are refused and the certificate in use stays. `/metrics` says when each certificate expires and whether newer files were refused, with alert rules for both in [docs/observability.md](docs/observability.md#alert-rules).
- **`certgen`**: `cargo run -p certgen -- cluster --nodes 3 --out certs` makes a cluster CA and a certificate per node that works for both the HTTPS API and peer mTLS; `certgen node --id N` adds one later. It never overwrites a key without `--force`.
- **Not yet**: there is no certificate revocation, rate limiting, per-key ACL or audit log. Without peer TLS, keep the Raft port on a private network.

---

## Observability

Full metric catalog, Prometheus scrape config and alert rules in [docs/observability.md](docs/observability.md).

- **`GET /metrics`**: role, term, commit/applied/log indexes, apply lag, members and learners; counters for WAL syncs, dropped peer messages, snapshots, elections; latency histograms for WAL appends, snapshot writes and HTTP requests; per-peer replication gauges on the leader. HTTP metrics are labelled by route template, so clients cannot create new series.
- **`GET /dashboard`**: a single self-contained page (strict CSP, nothing external) that polls every node's `/health` and flags a stale leader. `?nodes=host:port,...` picks the nodes.
- **`GET /ws`**: the `/health` document pushed on every change.
- **Logs**: structured JSON via `tracing`.

---

## Chaos Testing CLI

[`crates/chaos`](crates/chaos) injects failures into a running cluster without the nodes knowing chaos testing exists.
It works on Linux, macOS and Windows, against local processes or Docker containers, at any cluster size.

```bash
cargo run -p chaos -- --cluster compose status               # every node side by side, and what it adds up to
cargo run -p chaos -- --cluster compose partition --node 2   # cut node 2 off (docker network disconnect)
cargo run -p chaos -- --cluster compose heal --all           # undo every partition
cargo run -p chaos -- --cluster compose pause --node 1       # freeze the leader: a hung process, not a dead one
cargo run -p chaos -- --cluster compose kill --node 3        # then: restart --node 3
cargo run -p chaos -- --cluster local:5 kill --node 4        # local process, found by its Raft port
cargo run -p chaos -- --cluster local kill --node 2 --dry-run   # show the commands, run nothing
```

Every Docker command above has been run against the real Compose cluster: kill and restart (the node rejoins from its
volume and catches up), pause and resume, partition of the leader (the majority elects another and keeps writing; after
`heal` the old leader rejoins as a follower at the same commit index). `status` ends with what the table adds up to,
for example:

```text
degraded: node(s) [3] did not answer; the cluster can lose 1 more before writes stop
ok: node 1 leads term 4
```

A node that answers but does not follow the leader (cut off from it, or holding a peer certificate from another CA)
is no help to a majority either, and is reported the same way:

```text
degraded: node(s) [5] answer but do not follow leader 2 (277 entries behind): cut off from it, or unable to talk to it (a peer certificate from another CA?); the cluster can lose 1 more before writes stop
```

**Which cluster** (`--cluster` or `QUORUM_CHAOS_CLUSTER`): `local:N` is the
[local layout](#run-a-3-node-cluster-locally) with N nodes (API `800i`, Raft `700i`; default `local:3`),
`compose:N` is the Docker Compose cluster (containers `quorum-nodeI` on `quorum-net`; default 5), and anything else is
a JSON file:

```json
{ "backend": "docker", "docker_network": "lab",
  "nodes": [ { "id": 1, "api": "10.0.0.1:8000", "raft_port": 7000, "container": "db1", "alias": "db1" } ] }
```

| Command | Docker backend (any OS) | Local, Linux / macOS | Local, Windows |
|---|---|---|---|
| `kill` | `docker kill` | `kill -KILL` (pid from `lsof`) | `taskkill /F` (pid from `netstat`) |
| `pause` / `resume` | `docker pause` / `unpause` | `kill -STOP` / `-CONT` | not supported |
| `restart` | `docker start` | start the node again yourself | start the node again yourself |
| `partition` / `heal` | `docker network disconnect` / `connect --alias` | Linux: `iptables` rules (root); macOS: not supported | `netsh` rule (Administrator) |

`status` reads `/health` from every node, over HTTPS with `--https` / `--ca certs/ca.pem` and with an API token from
`--token` or `QUORUM_TOKEN`. It flags two leaders in one term as a safety violation, explains a cut-off leader that
has not stepped down yet, and says when no majority answers.

What the partitions really cut:

- **Docker** takes the container off the network in both directions, a real partition (its published API port goes
  dark until `heal`). Healing gives back the service-name alias the other nodes dial.
- **Linux iptables** blocks connections to the node's Raft port and packets it sends from that port; connections the
  node opens to the other nodes' ports still work, so on one host it is a one-sided partition.
- **Windows netsh** blocks inbound connections to the Raft port, and Windows Firewall does **not** filter loopback, so
  it only affects nodes that reach each other over a real network address. Use Docker on one machine.

Every command is built by a pure function and tested for every platform and backend, whatever machine runs the tests.
---

## Testing Strategy

```mermaid
flowchart TB
    subgraph L1["Layer 1: the algorithm in isolation (raft-core)"]
        T1["pure functions over plain structs<br/>no network, no disk, no timers"]
    end
    subgraph L2["Layer 2: infrastructure (storage, transport, client)"]
        T2["WAL recovery and torn tails, snapshot format,<br/>framing over a real socket, SDK against scripted servers"]
    end
    subgraph L3["Layer 3: node unit tests (cluster/, config, auth, metrics, tls)"]
        T3["role transitions, batching, ReadIndex,<br/>membership, snapshots, token table, Prometheus output"]
    end
    subgraph L4["Layer 4: multi-node integration (node/tests)"]
        T4["real Cluster tasks with real WAL directories,<br/>crash / restart / partition harness,<br/>real HTTP, real TLS, the real binary"]
    end
    L1 --> L2 --> L3 --> L4
```

Beyond the tests themselves, every phase was checked with:

- **Mutation checks**: each new mechanism is deliberately broken and a test must fail (well over 150 mutations across the phases, all caught).
- **Slow-disk runs**: an `LD_PRELOAD` shim delays every `fsync` by 80–250 ms to expose timing assumptions.
- **Real multi-process runs** over TCP: `kill -9` the leader, restart nodes, join and remove members, compare data afterwards.
- **Repeat runs** of new suites to catch flakiness, and a stress run of every node test binary at once (far more load than `cargo test`'s one binary at a time).

### Integration suites (`crates/node/tests`)

| Suite | What it proves |
|---|---|
| `cluster_integration_test` | One leader per term; zero data loss after a hard leader crash |
| `election_stability_test` | Pre-vote and check-quorum: isolated nodes cannot disrupt, cut-off leaders step down |
| `request_lifecycle_test` | Deadlines, `503`/`504`, `outcome_unknown`, pending writes failed on leadership loss |
| `read_index_test` | Reads are linearizable; a deposed leader or a cut-off follower cannot serve stale data |
| `simulation_test` | Seeded runs on virtual time with random faults; every history passes the linearizability checker (`common/linearizability.rs`) |
| `backpressure_test` | Bounded queues, `Retry-After`, group commit, torn-WAL recovery |
| `membership_test` | Add / remove / self-removal, learner catch-up, non-member votes refused |
| `snapshot_test` | Compaction, restart from a snapshot, chunked transfer to lagging and new nodes, a dead or slow node not holding back the log |
| `backup_test` | A backup under load holds every acknowledged write; the real program restores it into a new cluster that works; an old node beside restored ones cannot win; roles, one at a time, abandoned downloads, refusals |
| `api_test` / `sdk_test` | Status codes, transactions, a counter raised by compare-and-set through a leader change, binary values, key rules, SDK retries and leader tracking against a real cluster |
| `session_test` | A retried write is applied once: after a later write, on a new leader, after a snapshot and a full restart, over HTTP and through the SDK; a refused transaction stays refused; idle sessions close alike on every node through snapshots and restarts |
| `auth_test` / `tls_test` | Role matrix, refused requests change nothing, HTTPS by IP and by name, untrusted CAs refused |
| `observability_test` | Strict Prometheus parser, metrics agree with `/health`, keys never create series |
| `handover_test` | A stopping leader hands over faster than an election timeout, in one election; writes racing it are applied or redirected, never unknown; a cut-off leader still stops in time |
| `shutdown_test` | The real binary on SIGTERM and SIGINT (Unix only): ends at once with code 0 whatever connections are open, data kept; three real nodes change leader within a second when the leader is stopped |
| `startup_config_test` | The real binary: bad settings refuse to start, secrets never logged |

Plus `crates/client/tests/behaviour_test.rs` (the SDK against scripted fake servers) and `crates/node/tests/dashboard_logic.js` (the dashboard's logic in a Node VM, run by CI).

### Seeded simulation and the linearizability checker

[`simulation_test.rs`](crates/node/tests/simulation_test.rs) runs a five-node cluster on **virtual time** (tokio's
paused clock jumps straight to the next timer whenever every task is waiting), so ten seconds of cluster life take
seconds of real time. Four clients read, write, compare-and-set and delete three keys, one of them inside a client session that resends
writes with an unknown outcome. Now and then one lists all three at once, which is checked as a read of each. A fault injector heals, isolates, partitions, crashes and restarts nodes every
200-900 ms (at most two of five down).

Every operation is recorded with its invocation and its answer. Afterwards
[`common/linearizability.rs`](crates/node/tests/common/linearizability.rs) checks the history key by key (Wing & Gong
search with Lowe's memoisation): it must be explainable by one copy of the map executing every operation at a single
instant inside its own window. A write that never got a definite answer may land anywhere after it was sent, or never.

A second workload moves money between four accounts under the same faults, each transfer one transaction that also writes a
receipt. At the end the balances must be exactly what the receipts add up to, every confirmed transfer must have its
receipt, and no refused one may. All the while a client lists the accounts, and every page must add up to the same total.

A third writes keys that expire after one to three seconds and looks at them on every node. No confirmed key may be gone
before its time, none may come back, and in the end no node may hold any.

The fault schedule, the workload and every election timeout come from one seed (raft-core reads time and randomness
through [`clock.rs`](crates/raft-core/src/clock.rs), which the test points at the virtual clock and a seeded
generator). A failing run prints its seed:

```bash
QUORUM_SIM_SEEDS=17 cargo test -p node --test simulation_test        # replay one seed
QUORUM_SIM_SEEDS=1..200 cargo test -p node --test simulation_test    # try many
```

The task scheduler and hash-map ordering are not seeded, so a replay repeats the faults and the workload but is not
guaranteed to interleave every message identically. The checker is itself tested on hand-made histories and on a real
stale read (a cut-off leader in local read mode).

```bash
cargo test --workspace --no-fail-fast                     # everything
cargo test -p raft-core                                   # algorithm only
cargo test -p node --test cluster_integration_test        # the crash-survival tests
node crates/node/tests/dashboard_logic.js                 # dashboard checks
```

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) builds with `--locked`, runs every test binary, the dashboard checks, `cargo fmt --check` and `cargo clippy -D warnings`, fills one node's disk while the cluster is written to ([`scripts/full_disk.py`](scripts/full_disk.py)), rehearses a restore ([`scripts/backup_drill.py`](scripts/backup_drill.py)), runs the cluster tests again with every node's data on the disk (`QUORUM_TEST_DATA=disk`), and builds the Docker image. [`dependencies.yml`](.github/workflows/dependencies.yml) checks the dependencies for known vulnerabilities, every week and whenever they change.

---

## Bugs This Project Found (and Fixed)

**1. Stranded commits after a leader crash.** The first leader-crash integration test failed: an entry replicated to a majority just before the leader died was durable but stuck, because the current-term-only commit rule (correctly) stopped the new leader from committing it. The fix, from §8 of the paper: every new leader appends a `NoOp` in its own term.

**2. Leader livelock on a slow disk.** Running three real nodes on a laptop whose repository drive was a spinning disk (25 ms for one 4 KB flush, up to 900 ms with three nodes flushing at once) produced endless elections: a leader busy in `fsync` sends no heartbeats, so with a hard-coded 150–300 ms election timeout it was replaced again and again. Reproduced with a 250 ms `fsync` shim: 0 of 40 writes applied and 145 elections. With the timeout made configurable and defaulting to 1 s: 40 of 40 applied, one election.

**3. Machines that vanish instead of refusing.** On one computer a killed node's connections are closed at once. The first run on [five real machines](docs/benchmarks.md#results-five-machines-in-three-data-centres) showed what happens when they are not: after the leader's machine lost its power the cluster had a new leader in 2 s, but users of the client library waited 7 to 10 s, and a node cut off for a minute needed 38 to 40 s more to hear from the others. Now 2.0 to 2.2 s and about 1 s.

**4. Clients that vanish.** In [48 hours under faults](docs/benchmarks.md#results-48-hours-under-faults) nothing was lost, but the two nodes that were never restarted slowly collected open files: when the network failed while a client closed its connection, the node never heard of it and kept the connection for ever. Nodes now check on a quiet client after a minute and let go of one that is gone 90 seconds later. The same run's rehearsal showed that the first request on every new HTTPS connection waited about 40 ms for no reason; now 1 to 2 ms.

**5. Smaller ones caught by verification**: the dashboard reported a lone stale leader as healthy; heartbeats were being timed as WAL appends, hiding slow `fsync`s in the latency quantiles; leader contact had to be stamped *after* durable writes or a slow disk defeated pre-vote; and on Windows, handing a non-certificate to the platform TLS library crashed the process, so the SDK now validates PEM in pure Rust first.

---

## Safety Properties Checklist

| Raft property | Enforced by | Evidence |
|---|---|---|
| **Election safety**: at most one leader per term | One durable vote per term, strict-majority `VoteTally` | `raft-core` election tests, `cluster_integration_test` |
| **Leader completeness** | Up-to-date-log vote restriction | `rejects_vote_when_candidate_log_is_behind` |
| **Log matching** | `prev_log_index/term` check, conflict-only truncation | `replication.rs` tests |
| **Leader append-only** | Leader only appends | Code structure |
| **State-machine safety** | Apply only up to `commit_index`, in order | `apply_committed_entries`, integration tests |
| **Current-term-only direct commit** | `advance_commit_index` guard | `commit_index_only_advances_for_current_term_entries` |
| **No stranded commits** | No-op on election | `cluster_survives_leader_crash_with_zero_data_loss` |
| **Votes survive crashes** | `hard.state` `fsync`ed before replying | `hard_state.rs`, crash/restart harness |
| **Linearizable reads** | ReadIndex with heartbeat-round confirmation | `read_index_test`, `simulation_test` |
| **Linearizability overall** | Writes, reads and session retries under random faults | `simulation_test` + checker |
| **Safe membership changes** | One single-server change at a time, effective on append | `membership_test` |
| **Durability before ack** | WAL `fsync` before counting or acknowledging | `Wal::append_batch`, `backpressure_test` |

---

## Performance

Measured with [`crates/bench`](crates/bench) on a laptop (i7-7500U, 3 nodes on one machine, release build); full
method, HDD numbers and caveats in [docs/benchmarks.md](docs/benchmarks.md).

| Data on SSD, 128 B values | Throughput | p50 | p99 |
|---|---:|---:|---:|
| Writes, 1 client | 340 /s | 2.8 ms | 5.0 ms |
| Writes, 64 clients (group commit) | 2,757 /s | 20.0 ms | 86.5 ms |
| Linearizable reads, 16 clients | 12,292 /s | 1.0 ms | 5.4 ms |
| Leader killed under load | writes resume in **1.8-2.3 s**; with a client session no write is left "unknown" | | |

On five machines in three data centres, with HTTPS, tokens and mutual TLS:

| AWS, c7i-flex.large (2 vCPU), 128 B values | Throughput | p50 | p99 |
|---|---:|---:|---:|
| Writes, 1 client | 110-128 /s | 7.8-9.1 ms | 8.7-9.9 ms |
| Writes, 256 clients | 16,000-17,000 /s | 14.5-15.5 ms | 23-24 ms |
| Linearizable reads, 64 clients | 17,700-29,600 /s | 2.1-3.6 ms | 3.1-4.6 ms |
| The leader's machine, or its whole data centre, loses power | writes resume in **2.0-2.3 s**, nothing acknowledged is lost | | |

Five such machines also ran for [48 hours under 452 faults](docs/benchmarks.md#results-48-hours-under-faults): every one of 16.8 million writes was right on every node, and the last hours were as fast as the first.

The 5-node Docker Compose cluster under Docker Desktop is about 100 times slower on the same laptop (2.8 to 129 writes/s,
182 reads/s): flushes through the WSL2 virtual disk take 38-118 ms and port forwarding adds 30-320 ms per request,
both measured. Failover there took 1.5-3.2 s. Details in [docs/benchmarks.md](docs/benchmarks.md#results-the-docker-compose-cluster).

```bash
cargo run --release -p bench -- --nodes 1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003 --concurrency 16
```

---

## Known Limitations

- **Peer TLS is opt-in, and trust is the whole CA.** Without the `QUORUM_PEER_TLS_*` settings anyone who can reach `QUORUM_LISTEN_ADDR` can speak Raft to the node. With them, a certificate from the cluster CA is accepted as the node it names; whoever holds the CA key can make one for any node.
- **De-duplication needs a session.** Writes sent without `Quorum-Client-Id` / `Quorum-Seq` (plain HTTP, or the SDK before `open_session`) are not recognised when retried. Without `QUORUM_SESSION_TIMEOUT_SECS` an idle session stays until 50,000 newer ones push it out; with it, a client idle for longer than the limit finds its session closed and must open a new one.
- **No way back after an upgrade is complete**, except from a backup. `QUORUM_MAX_CLUSTER_VERSION` puts that moment off; see [docs/upgrading.md](docs/upgrading.md). Builds before Phase 60 do not take part in this: go to that one first.
- **Transactions compare values, not versions**, and several keys are read at one instant only if they fit in one page of a listing.
- **Expiry follows the leader's clock.** A leader whose clock is ahead removes keys that much too early.
- **Data in memory must fit there twice** (`QUORUM_DATA=memory`): a node installing a snapshot holds the old and the new state for a moment. With `QUORUM_DATA=disk` the disk must have room for that instead, and for one more copy on a leader that sends a snapshot or takes a backup.
- **The data file never shrinks.** Room that deleted keys leave is used again, but not given back to the system.
- **Adding a node takes as long as copying the data.** The request stays open until then; ending it ends the attempt, and the next one starts from the beginning if the snapshot has been replaced by a newer one meanwhile.
- **A member on a slow link needs matching timing.** Heartbeats queue behind the log entries sent to it: if one message of `QUORUM_MAX_APPEND_BYTES` takes longer than the election timeout to arrive, the member starts elections. Lower the message size or raise `QUORUM_ELECTION_TIMEOUT_MS`.
- **Election timing must stay above the slowest `fsync`** on the machine; see [Troubleshooting](#troubleshooting).
- **Local partitions are partial.** On one host, iptables cannot tell which process opened a connection and Windows Firewall ignores loopback; the Docker backend is the real partition. macOS local partitions and Windows pause are not supported.

---

## Roadmap

- [x] Persist `current_term` and `voted_for`
- [x] Self-describing `AppendEntriesResponse`, conflict-only truncation, WAL mirroring
- [x] Request deadlines, `outcome_unknown`, fail pending writes on step-down
- [x] Pre-vote and check-quorum
- [x] Linearizable reads (ReadIndex)
- [x] Backpressure, group commit, torn-WAL recovery
- [x] Membership changes with learners
- [x] Snapshots, log compaction, InstallSnapshot
- [x] Binary-safe API, key validation, hardened SDK
- [x] Prometheus metrics, dashboard, alert rules
- [x] API tokens with roles, TLS for the HTTP API
- [x] Split the cluster event loop into focused submodules
- [x] Mutual TLS on the peer port
- [x] A `certgen` tool for a cluster CA and node certificates
- [x] Client sessions: exactly-once writes and safe SDK retries
- [x] Seeded simulation and a linearizability checker
- [x] Cross-platform chaos CLI (Linux, macOS, Docker, any cluster size)
- [x] Published benchmarks: throughput, p99 latency, failover time ([docs/benchmarks.md](docs/benchmarks.md))
- [x] Reliable timing-sensitive tests
- [x] Docker end to end: chaos and benchmarks against the Compose cluster, with and without peer mutual TLS
- [x] Readable certificate errors in the logs
- [x] A lock on the storage directory and a separate heartbeat setting
- [x] Per-record checksums in the WAL
- [x] Peer certificates tied to node ids
- [x] Snapshots built and sent off the event loop, as a stream
- [x] `AppendEntries` messages limited in size
- [x] Certificate reload without a restart
- [x] Time-based expiry of client sessions
- [x] A limit on the log kept for a dead member
- [x] Certificate expiry in the metrics, with alert rules
- [x] A clean stop on SIGTERM, and a rolling upgrade tried on Docker
- [x] A stopping leader hands leadership over
- [x] Snapshots sent and received through files, a transfer resumed after a restart
- [x] Linearizable reads answered by followers
- [x] Reads share heartbeat rounds
- [x] The log trimmed without stopping the node
- [x] Tried on five machines in three data centres: power loss, a lost data centre, network cuts, rolling restarts
- [x] 48 hours on those machines with a fault every few minutes, every key checked each hour
- [x] Backup of a running cluster and restore into a new one
- [x] Upgrades node by node, with old and new builds agreeing on what they may write
- [x] Compare-and-set and transactions over several keys
- [x] Keys listed by prefix, and keys that expire
- [x] Keys and values on the disk, for more data than fits in memory
- [x] Every file tested against damage, a full disk tried in CI, dependencies checked for known vulnerabilities
- [x] A slow member no longer holds back the leader's log, nor slows down writes

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| No node ever reports `Leader` | Fewer than a majority up or reachable | Check `docker compose ps`; `RUST_LOG=debug` shows unreachable peers |
| Terms keep climbing, leaders keep changing | Election timeout shorter than the disk's `fsync` time | Raise `QUORUM_ELECTION_TIMEOUT_MS`; compare with the WAL append p99 in `/metrics` |
| Every node is `Follower` | Wrong `QUORUM_PEERS` host/port | Peers must use the **Raft** port (7000), not the API port |
| `is_leader: false`, `leader_hint: null` | Election in progress | Retry after a moment; the SDK does this |
| `503` with `Retry-After` | Queue full, or a new leader not ready yet | Back off and retry; the SDK does this |
| `503`/`504` with `outcome_unknown: true` | Leadership lost or deadline passed mid-write | Read the key to find out whether it applied |
| Many test failures right after a rebuild | Machine busy (antivirus scanning new binaries) | Rerun; exclude `target/` and `%TEMP%` from real-time scanning |
| `LNK1207` on Windows | Stale PDB | `Stop-Process -Name mspdbsrv`, then `cargo clean -p node` |
| Node exits with "corrupt WAL: the record at byte N fails its checksum" | The log file was damaged on disk (bad sector, failing drive) | Check the disk; replace the node (remove it from the cluster, add a new one) or restore its data directory. Do not delete the WAL and restart under the same id: the node could forget votes and entries it acknowledged |
| Node exits with "cannot read a committed command" | An older version was started on the data of a newer one, or runs beside it | Start the node with the newer version; its data is intact |
| Node exits with "the hard-state file is damaged" | The file with its term and vote was damaged on disk | Check the disk; replace the node (remove it from the cluster, add a new one). Do not delete the file: the node could vote twice in one term |
| Node exits with "No space left on device" | The disk is full | Make room and start it again: every write it acknowledged is there, and it catches up on the rest |
| `chaos partition` has no effect | Not elevated, wrong backend, or Windows loopback (never filtered) | Run as root / Administrator; use `--cluster compose` for nodes in Docker or on one Windows machine |

---

## Project Stats

| | |
|---|---|
| Workspace crates | **9** (`encoding`, `raft-core`, `storage`, `transport`, `node`, `client`, `chaos`, `certgen`, `bench`) |
| Rust | ~40k lines of source (including unit tests) + ~12k lines of integration tests |
| Tests | **1033** |
| Consensus | Implemented from the paper and dissertation, no consensus library |
| Runtime | Tokio, single-owner event loop per node |
| API | Axum 0.8: REST + WebSocket, rustls |
| Serialization | own `encoding` crate (wire + disk), `serde_json` (HTTP) |

---

## References

- Diego Ongaro and John Ousterhout. [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (USENIX ATC 2014).
- Diego Ongaro. [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation) (PhD dissertation): membership changes, log compaction, linearizable reads, pre-vote.
- [raft.github.io](https://raft.github.io/): visualizations and the Raft mailing list.

---

## License

MIT, see [LICENSE](LICENSE).

Repository: [github.com/MuaazTasawar/quorum](https://github.com/MuaazTasawar/quorum)
