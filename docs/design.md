# Design

How Quorum works inside: the processes, the consensus algorithm, the files and the wire format.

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
├── CHANGELOG.md                # what changed, and what a version number promises
├── docs/
│   ├── operations.md           # setting up, watching and repairing a cluster on real machines
│   ├── configuration.md        # every setting of a node
│   ├── api.md, client.md       # the HTTP API, the Rust client library
│   ├── design.md               # this page
│   ├── features.md             # every feature, the known limits, the roadmap
│   ├── testing.md              # test layers, the simulation, the chaos tool, bugs found
│   ├── benchmarks.md           # all measurements
│   ├── media/                  # the screenshots and the video of the README
│   ├── local-clusters.md       # clusters on one computer, the demo
│   ├── backup.md               # taking, checking and restoring backups
│   ├── upgrading.md            # one node at a time, which builds work together, going back
│   ├── observability.md        # metric catalog, scrape config, alert rules
│   └── security.md             # tokens, TLS, what is not protected yet
│
└── scripts/
    ├── package.py              # builds and packs the programs for a release
    ├── try_package.py          # runs a cluster from such a package: crash, replaced node, backup, restore
    ├── check_links.py          # every link between the documents leads somewhere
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
- **When it does not:** each such read costs an extra trip to the leader and waits behind the follower's own disk writes. With 10% writes, throughput fell by about 18%, and with all three nodes competing for one laptop's CPU everything got slower. That is why it is off by default: see [docs/benchmarks.md](benchmarks.md#results-reads-spread-over-all-nodes).
- **Turn it on only when every node runs this version or newer.** An older node closes the connection when it is asked.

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

Implemented in [`raft-core/src/election.rs`](../crates/raft-core/src/election.rs).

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

Implemented in [`raft-core/src/replication.rs`](../crates/raft-core/src/replication.rs).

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

Implemented in [`raft-core/src/membership.rs`](../crates/raft-core/src/membership.rs), following the single-server approach of Ongaro's dissertation (§4.1).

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

**Nor does a slow one.** A member that answers, but cannot keep up with the writes, is sent a snapshot instead of the log once the log kept for it is over `QUORUM_MAX_LAG_BYTES` **and larger than the snapshot**: from there on the snapshot is the shorter way, so the switch never costs the member time. A transfer that has begun is always finished, and the log after that snapshot is kept meanwhile, so the log is limited to that size plus what is written during one transfer. `quorum_peer_outrun_total{peer}` counts how often it happens; a member for which it keeps rising is too slow for the cluster's writes. While a member holds the log back, the log file is rewritten only when at least half as many entries can go as stay, so its answers do not slow the writes down: see [docs/benchmarks.md](benchmarks.md#results-a-member-on-a-slow-link).

With 100 MB of state the slowest write while a snapshot is taken went from about 3 s (long enough to lose the leader) to under 0.2 s: see [docs/benchmarks.md](benchmarks.md#results-writes-during-a-snapshot).

### Timing parameters

| Parameter | Value | Where | Rationale |
|---|---|---|---|
| Election timeout | random 1–2 s (`QUORUM_ELECTION_TIMEOUT_MS` to 2×) | `ElectionTimeoutConfig::from_min` | Must stay well above the slowest `fsync` on the machine (see [bugs](testing.md#bugs-this-project-found-and-fixed)) |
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

## Storage and Durability

All state lives under `QUORUM_STORAGE_DIR`, owned by the `Persistence` facade in [`storage/src/persistence.rs`](../crates/storage/src/persistence.rs).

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

Entries, snapshots and messages are written with the small [`encoding`](../crates/encoding/src/lib.rs) crate: fields in order,
numbers little-endian at their full width, lengths as `u64`, enum variants as a `u32` index. These are the bytes the
`bincode` 1 library wrote before; [recorded ones](../crates/storage/src/formats.txt) are compared in the tests.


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
  [docs/benchmarks.md](benchmarks.md#results-more-data-than-memory).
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
key expires, and since version 6 the [cluster version](upgrading.md#the-cluster-version). Version 6 is only written
once the cluster version is 1 or more, so that until then older builds can read it. Version 1 files still load (as no
sessions), version 2 files as sessions with no time yet, version 3 files as sessions with nothing refused, and version 4
files as keys that do not expire.
An unknown version, bad magic, truncation, a checksum mismatch or bytes left over after the state (a damaged version number) is an error, never "no snapshot". The snapshot is saved durably **first**, and only then is the WAL trimmed; an interrupted compaction is finished on the next start.

## Networking and Wire Protocol

### Frame layout

```text
 ┌──────────────────┬──────────────────────────────┐
 │ length: u32 (LE) │ RpcMessage                   │
 └──────────────────┴──────────────────────────────┘
   max 64 MiB: larger claimed lengths return FrameTooLarge immediately
```

### Connection topology

Each node **dials every peer** and **accepts every peer's dial**, so there are two TCP connections between any two nodes, one per direction. A node sends everything for a peer, requests and responses alike, over its own outbound connection; inbound connections are read-only. The first frame on a connection must be `Hello`: the node's id, and which [cluster versions](upgrading.md#the-cluster-version) it supports and agrees to. Dialers reconnect every 500 ms, so nodes can start in any order; one attempt lasts at most 2 s. `TCP_NODELAY` is set on both sides. A connection on which nothing has been confirmed for 5 s is given up and made again (Linux; elsewhere the system decides, on Windows after about 20 s): otherwise a node cut off for a minute would stay out of reach for much longer than the cut.

With the `QUORUM_PEER_TLS_*` settings every one of these connections is **mutual TLS** (ALPN `quorum-raft/1`): the dialer verifies the peer's certificate against the cluster CA, the host it dialed and the node id it expects, the acceptor requires a certificate from the same CA, and only then is `Hello` read, which must name the node the certificate is for. A message naming another node as its sender is dropped. See [docs/security.md](security.md#mutual-tls-for-the-peer-raft-port).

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

## References

- Diego Ongaro and John Ousterhout. [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (USENIX ATC 2014).
- Diego Ongaro. [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation) (PhD dissertation): membership changes, log compaction, linearizable reads, pre-vote.
- [raft.github.io](https://raft.github.io/): visualizations and the Raft mailing list.
